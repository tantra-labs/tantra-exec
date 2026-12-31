//! Zerodha Kite postback (webhook) receiver.
//!
//! Kite Connect POSTs a JSON payload to the app's registered `postback_url`
//! when an order's status changes (`COMPLETE`, `REJECTED`, `CANCELLED`,
//! `UPDATE`). Per the Kite Connect postback contract:
//!
//! > `checksum` is the SHA-256 hash of (`order_id` + `order_timestamp` +
//! > `api_secret`).
//!
//! The listener verifies that digest (constant-time compare), tracks
//! cumulative `filled_quantity` per order, and emits canonical
//! [`BrokerExecutionEvent`]s into an [`ExecutionStream`] fed over mpsc.
//!
//! <https://kite.trade/docs/connect/v3/postback/>

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use chrono::Utc;
use serde_json::Value;

use tantra_core::ports::FeeSchedulePort;
use tantra_core::{FillReport, InstrumentId, OrderSide, OrderStatus, Price, Quantity};
use tantra_exec_auth::crypto::sha256_hex;
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, CorrelationKey, DecodedOrderTag, FillFeeInput,
    OrderCorrelationStore, UnmatchedOrderUpdate, UnmatchedReason, WireFeeFields, resolve_fill_fees,
};

/// Correlation lookup handed to the decoder: store plus the account name the
/// postbacks belong to.
pub type PostbackCorrelation<'a> = Option<(&'a dyn OrderCorrelationStore, &'a str)>;

/// Default postback route path.
pub const POSTBACK_DEFAULT_PATH: &str = "/postback";

/// Postback listener configuration.
#[derive(Clone)]
pub struct PostbackConfig {
    /// Bind address of the webhook server.
    pub addr: SocketAddr,
    /// Route path Kite posts to (defaults to [`POSTBACK_DEFAULT_PATH`]).
    pub path: String,
    /// Kite Connect API secret used for checksum verification.
    pub api_secret: tantra_core::SecretString,
    /// Optional `(store, account)` used to resolve a fill's client order id
    /// when the postback tag is not an exact client UUID.
    pub correlation: Option<(Arc<dyn OrderCorrelationStore>, String)>,
    /// Optional statutory fee estimator used when a postback omits fees.
    pub fee_estimator: Option<Arc<dyn FeeSchedulePort>>,
}

impl std::fmt::Debug for PostbackConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostbackConfig")
            .field("addr", &self.addr)
            .field("path", &self.path)
            .field("api_secret", &"[REDACTED]")
            .field("correlation", &self.correlation.is_some())
            .field("fee_estimator", &self.fee_estimator.is_some())
            .finish()
    }
}

impl PostbackConfig {
    /// Config with the default `/postback` route path.
    pub fn new(addr: SocketAddr, api_secret: impl Into<String>) -> Self {
        Self {
            addr,
            path: POSTBACK_DEFAULT_PATH.to_string(),
            api_secret: tantra_core::SecretString::new(api_secret),
            correlation: None,
            fee_estimator: None,
        }
    }

    /// Resolve fill client ids through `store`, scoped to broker `account`.
    #[must_use]
    pub fn with_correlation_store(
        mut self,
        store: Arc<dyn OrderCorrelationStore>,
        account: impl Into<String>,
    ) -> Self {
        self.correlation = Some((store, account.into()));
        self
    }

    /// Attach an optional statutory [`FeeSchedulePort`] used when postbacks
    /// omit itemized or total fees.
    #[must_use]
    pub fn with_fee_estimator(mut self, estimator: Arc<dyn FeeSchedulePort>) -> Self {
        self.fee_estimator = Some(estimator);
        self
    }
}

/// Compute the Kite postback checksum: SHA-256 hex of
/// `order_id + order_timestamp + api_secret` (lowercase hex).
pub fn postback_checksum(api_secret: &str, order_id: &str, order_timestamp: &str) -> String {
    let input = format!("{order_id}{order_timestamp}{api_secret}");
    sha256_hex(input.as_bytes())
}

/// Constant-time verification of the postback checksum.
///
/// Reveals no timing information about how many leading hex characters
/// matched; mismatches or malformed input map to `false`.
pub fn verify_postback_checksum(
    api_secret: &str,
    order_id: &str,
    order_timestamp: &str,
    checksum: &str,
) -> bool {
    let expected = postback_checksum(api_secret, order_id, order_timestamp);
    ct_bytes_equal(
        &expected.into_bytes(),
        &checksum.to_lowercase().into_bytes(),
    )
}

/// Length-checked constant-time byte equality (XOR accumulation).
const fn ct_bytes_equal(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut acc = 0u8;
    let mut i = 0;
    while i < a.len() {
        acc |= a[i] ^ b[i];
        i += 1;
    }
    acc == 0
}

/// Kite postback webhook payload (required digest fields mandatory; the rest
/// tolerant because the exchange attaches `meta`/`guid` freely).
#[derive(Debug, Clone, serde::Deserialize)]
pub struct KitePostback {
    /// Unique order ID
    pub order_id: String,
    /// Exchange-generated order id (orders that never reach the exchange: null)
    #[serde(default)]
    pub exchange_order_id: Option<String>,
    /// COMPLETE | REJECTED | CANCELLED | UPDATE
    #[serde(default)]
    pub status: Option<String>,
    /// Checksum input part 2: timestamp at which the order was registered
    pub order_timestamp: String,
    /// Cumulative filled quantity
    #[serde(default)]
    pub filled_quantity: Option<Value>,
    /// Ordered quantity
    #[serde(default)]
    pub quantity: Option<Value>,
    /// Average execution price (float on the wire)
    #[serde(default)]
    pub average_price: Option<Value>,
    /// Order price (LIMIT orders)
    #[serde(default)]
    pub price: Option<Value>,
    /// Exchange tradingsymbol
    #[serde(default)]
    pub tradingsymbol: Option<String>,
    /// Exchange segment
    #[serde(default)]
    pub exchange: Option<String>,
    /// BUY or SELL
    #[serde(default)]
    pub transaction_type: Option<String>,
    /// Margin product (CNC/MIS/...)
    #[serde(default)]
    pub product: Option<String>,
    /// SEBI algo tag placed with the order (our canonical algo_id)
    #[serde(default)]
    pub tag: Option<String>,
    /// SHA-256 digest of (order_id + order_timestamp + api_secret)
    #[serde(default)]
    pub checksum: Option<String>,
    /// Human-readable rejection/status message
    #[serde(default)]
    pub status_message: Option<String>,
    /// Raw status message from the OMS
    #[serde(default)]
    pub status_message_raw: Option<String>,
    /// Optional fee / brokerage / breakdown fields when present in the payload.
    #[serde(flatten)]
    pub fees: WireFeeFields,
}

/// Per-order cumulative fill state: `(filled_quantity, last cumulative average price)`.
pub type FillProgress = (u64, Option<Price>);

/// Decode a postback JSON body into canonical events, verifying each
/// checksum and tracking cumulative fills for delta computation.
///
/// Accepts a single payload object or an array of payloads (Kite sends
/// batched arrays when several status changes collapse).
pub fn decode_postback_payload(
    payload: &Value,
    api_secret: &str,
    fills: &mut HashMap<String, FillProgress>,
    correlation: PostbackCorrelation<'_>,
) -> Result<Vec<BrokerExecutionEvent>, BrokerError> {
    decode_postback_payload_with_fees(payload, api_secret, fills, correlation, None)
}

/// Same as [`decode_postback_payload`], with an optional [`FeeSchedulePort`]
/// fallback when the postback payload omits fees.
pub fn decode_postback_payload_with_fees(
    payload: &Value,
    api_secret: &str,
    fills: &mut HashMap<String, FillProgress>,
    correlation: PostbackCorrelation<'_>,
    fee_estimator: Option<&dyn FeeSchedulePort>,
) -> Result<Vec<BrokerExecutionEvent>, BrokerError> {
    let items: Vec<&Value> = match payload {
        Value::Array(items) => items.iter().collect(),
        Value::Object(_) => vec![payload],
        _ => {
            return Err(BrokerError::InvalidRequest(
                "postback payload must be an object or array".into(),
            ));
        }
    };
    let mut events = Vec::new();
    for item in items {
        let pb: KitePostback = serde_json::from_value(item.clone())
            .map_err(|e| BrokerError::InvalidRequest(format!("malformed postback: {e}")))?;
        verify_postback(&pb, api_secret)?;
        if let Some(event) = postback_to_event(&pb, fills, correlation, fee_estimator) {
            events.push(event);
        }
    }
    Ok(events)
}

fn verify_postback(pb: &KitePostback, api_secret: &str) -> Result<(), BrokerError> {
    let checksum = pb
        .checksum
        .as_deref()
        .ok_or_else(|| BrokerError::InvalidRequest("postback missing checksum".into()))?;
    if !verify_postback_checksum(api_secret, &pb.order_id, &pb.order_timestamp, checksum) {
        return Err(BrokerError::Auth("postback checksum mismatch".into()));
    }
    Ok(())
}

/// Translate one verified postback into zero or one canonical event.
fn postback_to_event(
    pb: &KitePostback,
    fills: &mut HashMap<String, FillProgress>,
    correlation: PostbackCorrelation<'_>,
    fee_estimator: Option<&dyn FeeSchedulePort>,
) -> Option<BrokerExecutionEvent> {
    let status = pb.status.as_deref().unwrap_or_default().to_uppercase();
    let reason = pb
        .status_message
        .clone()
        .or_else(|| pb.status_message_raw.clone());
    match status.as_str() {
        "COMPLETE" | "UPDATE" => {
            let filled = pb
                .filled_quantity
                .as_ref()
                .and_then(tantra_exec_core::wire::integer_from_json)
                .unwrap_or(0);
            let filled = filled.max(0) as u64;
            let cum_price = position_price(pb.average_price.as_ref(), pb.price.as_ref());
            let previous = fills.get(&pb.order_id).copied().unwrap_or((0, None));
            let (prev, prev_avg) = previous;
            let stored = (filled, cum_price.or(prev_avg));
            fills.insert(pb.order_id.clone(), stored);
            if status == "COMPLETE" {
                // Terminal: drop the delta tracker; a replayed COMPLETE
                // re-emits the same fill id, deduped downstream.
                fills.remove(&pb.order_id);
            }
            if filled <= prev {
                if status == "COMPLETE" {
                    forget_correlation(&pb.order_id, correlation);
                }
                // UPDATE on modification with no new fill — nothing to report.
                return None;
            }
            let delta = filled - prev;
            let timestamp = wire_time(&pb.order_timestamp);
            let Some(client_order_id) = resolve_client_id(pb, correlation) else {
                return Some(BrokerExecutionEvent::Unmatched(UnmatchedOrderUpdate {
                    order_id: pb.order_id.clone(),
                    tag: pb.tag.clone(),
                    status: if status == "COMPLETE" {
                        OrderStatus::Filled
                    } else {
                        OrderStatus::PartiallyFilled
                    },
                    cumulative_filled: Quantity::from_u64(filled),
                    reason: UnmatchedReason::UnknownOrder,
                    timestamp,
                }));
            };
            if status == "COMPLETE" {
                forget_correlation(&pb.order_id, correlation);
            }
            let Some(cum_price) = cum_price else {
                tracing::warn!(order_id = %pb.order_id, "postback fill has no average or limit price; dropping malformed update");
                return None;
            };
            let Some(price) =
                tantra_exec_core::incremental_fill_price(prev, prev_avg, filled, cum_price)
            else {
                tracing::warn!(order_id = %pb.order_id, "postback fill has inconsistent cumulative average; dropping update");
                return None;
            };
            let instrument = InstrumentId::try_new(
                exchange_of(pb.exchange.as_deref())?,
                pb.tradingsymbol.clone().unwrap_or_default(),
            )
            .ok()?;
            let side = side_of(pb.transaction_type.as_deref());
            let quantity = Quantity::from_u64(delta);
            // Product from the broker update; Delivery when absent (core plan 0009).
            let product = pb
                .product
                .as_deref()
                .and_then(<tantra_core::Product as tantra_exec_core::ProductCodes>::from_zerodha)
                .unwrap_or(tantra_core::Product::Delivery);
            let (broker_fee, broker_breakdown) = pb.fees.resolve();
            let (fee, fee_breakdown) = resolve_fill_fees(FillFeeInput {
                broker_fee,
                broker_breakdown,
                estimator: fee_estimator,
                instrument: &instrument,
                side,
                price,
                quantity,
                product,
            });
            Some(BrokerExecutionEvent::Fill(FillReport {
                fill_id: format!("{}:{filled}", pb.order_id),
                order_id: pb.order_id.clone(),
                client_order_id: client_order_id.into(),
                instrument,
                side,
                price,
                quantity,
                algo_id: pb.tag.clone().unwrap_or_default().into(),
                timestamp,
                correlation_id: None,
                client_id: None,
                account_id: None,
                fee,
                fee_breakdown,
                trace_context: None,
                product,
            }))
        }
        "REJECTED" => {
            fills.remove(&pb.order_id);
            forget_correlation(&pb.order_id, correlation);
            Some(BrokerExecutionEvent::OrderRejected {
                order_id: Some(pb.order_id.clone()),
                reason: reason.unwrap_or_else(|| "rejected by broker".into()),
            })
        }
        "CANCELLED" | "AMO CANCELLED" => {
            fills.remove(&pb.order_id);
            forget_correlation(&pb.order_id, correlation);
            Some(BrokerExecutionEvent::OrderCancelled {
                order_id: pb.order_id.clone(),
                reason,
            })
        }
        _ => None,
    }
}

/// Remove a terminal order's correlation entry (when a store is configured).
fn forget_correlation(order_id: &str, correlation: PostbackCorrelation<'_>) {
    if let Some((store, account)) = correlation
        && let Err(error) = store.remove(&CorrelationKey::new(account, order_id.to_string()))
    {
        tracing::warn!(%error, order_id, "postback correlation remove failed");
    }
}

/// Client order id for a postback: the order tag's exact UUID when present
/// (recorded back into the store), else the correlation store entry.
fn resolve_client_id(
    pb: &KitePostback,
    correlation: PostbackCorrelation<'_>,
) -> Option<uuid::Uuid> {
    let key = correlation
        .map(|(store, account)| (store, CorrelationKey::new(account, pb.order_id.clone())));
    let from_tag = pb
        .tag
        .as_deref()
        .and_then(DecodedOrderTag::decode)
        .and_then(|decoded| decoded.exact_uuid());
    if let Some(id) = from_tag {
        if let Some((store, key)) = &key
            && let Err(error) = store.record(key, id)
        {
            tracing::warn!(%error, order_id = %pb.order_id, "postback correlation record failed");
        }
        return Some(id);
    }
    let (store, key) = key?;
    match store.resolve(&key) {
        Ok(found) => found,
        Err(error) => {
            tracing::warn!(%error, order_id = %pb.order_id, "postback correlation resolve failed");
            None
        }
    }
}

fn exchange_of(exchange: Option<&str>) -> Option<tantra_core::Exchange> {
    let token = exchange.unwrap_or_default();
    let mapped = crate::mapping::exchange(token);
    if mapped.is_none() {
        tracing::warn!(
            exchange = token,
            "zerodha postback with unsupported exchange"
        );
    }
    mapped
}

fn side_of(transaction_type: Option<&str>) -> OrderSide {
    crate::mapping::order_side(transaction_type.unwrap_or_default())
}

/// Fill price: average execution price when filled, else limit price when
/// nonzero (market fills never quote an order price).
fn position_price(average: Option<&Value>, limit: Option<&Value>) -> Option<Price> {
    let nonzero = |v: Option<&Value>| {
        v.and_then(tantra_exec_core::wire::price_from_json)
            .filter(|p| !p.value().is_zero())
    };
    nonzero(average).or_else(|| nonzero(limit))
}

fn wire_time(timestamp: &str) -> chrono::DateTime<Utc> {
    tantra_exec_core::wire::parse_broker_ist_datetime(timestamp).unwrap_or_else(Utc::now)
}
