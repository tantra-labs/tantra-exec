//! Kite Ticker order-update stream (`wss://ws.kite.trade`).
//!
//! Kite Ticker emits order updates as **text JSON frames** shaped
//! `{"type":"order","data":[{...}]}`; binary frames carry market-data ticks
//! and belong to the tantra-market "eye", not to execution. This module therefore
//! exposes:
//!
//! - [`parse_order_update_frame`] — pure text-frame → updates decoder
//! - [`KiteTickerOrderStream`] — [`ExecutionStream`] over a bounded text-frame
//!   channel with cumulative-fill delta tracking and injectable order-id →
//!   client-correlation lookup
//! - [`spawn_order_updates`] / [`spawn_order_updates_with_provider`] — live
//!   WebSocket connector with per-reconnect [`TokenProvider`] token fetch,
//!   retry/backoff, and keepalive pings
//!
//! <https://kite.trade/docs/connect/v3/websocket/>

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;
use tokio::sync::mpsc;

use tantra_core::{
    FillReport, InstrumentId, Money, OrderAck, OrderSide, OrderStatus, Price, Quantity,
};
use tantra_exec_auth::{StaticTokenProvider, TokenProvider};
use tantra_exec_core::wire;
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, CorrelationKey, DecodedOrderTag, ExecutionStream,
    OrderCorrelationStore, UnmatchedOrderUpdate, UnmatchedReason,
};

/// Default Kite Ticker endpoint.
pub const TICKER_WS_URL: &str = "wss://ws.kite.trade";

/// Bounded inbound frame buffer capacity for WS order streams.
pub const WS_FRAME_CHANNEL_CAPACITY: usize = 1024;

/// Scrub sensitive query-string secrets (such as `access_token=...`) from URLs
/// and tungstenite error strings before logging or returning [`BrokerError`].
pub fn redact_ws_query_secrets(input: &str) -> String {
    let mut out = input.to_string();
    for key in ["access_token=", "api_key="] {
        let mut cursor = 0;
        while let Some(rel) = out[cursor..].find(key) {
            let start = cursor + rel + key.len();
            let end = out[start..]
                .find(['&', ' ', '"', '\'', ')', '}'])
                .map_or(out.len(), |r| start + r);
            if &out[start..end] != "[REDACTED]" {
                out.replace_range(start..end, "[REDACTED]");
                cursor = start + "[REDACTED]".len();
            } else {
                cursor = end;
            }
        }
    }
    out
}

/// One order-update record from a Kite Ticker `type: "order"` frame.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct KiteTickerOrderUpdate {
    pub order_id: String,
    #[serde(default)]
    pub exchange_order_id: Option<String>,
    #[serde(default)]
    pub exchange: Option<String>,
    #[serde(default)]
    pub tradingsymbol: Option<String>,
    #[serde(default)]
    pub transaction_type: Option<String>,
    #[serde(default)]
    pub order_type: Option<String>,
    #[serde(default)]
    pub product: Option<String>,
    pub status: String,
    #[serde(default)]
    pub status_message: Option<String>,
    /// Ordered quantity (float on the wire)
    #[serde(default)]
    pub quantity: Option<Value>,
    /// Cumulative filled quantity (float on the wire)
    #[serde(default)]
    pub filled_quantity: Option<Value>,
    /// Order limit price
    #[serde(default)]
    pub price: Option<Value>,
    /// Average execution price
    #[serde(default)]
    pub average_price: Option<Value>,
    /// Trigger level for SL/CO legs
    #[serde(default)]
    pub trigger_at: Option<Value>,
    /// SEBI tag placed by the client (our algo_id)
    #[serde(default)]
    pub tag: Option<String>,
    #[serde(default)]
    pub placed_by: Option<String>,
    /// "2019-12-19T14:32:39" (IST naive) or null
    #[serde(default)]
    pub exchange_timestamp: Option<String>,
    /// Legacy timestamp field (IST naive)
    #[serde(default)]
    pub timestamp: Option<String>,
}

/// Parse a Kite Ticker text frame into order updates.
///
/// `type: "order"` frames yield updates (object or array payloads);
/// `type: "error"` frames fail the stream; any other frame type (market data
/// pings, unknown) yields an empty vec so execution-only consumers skip it.
pub fn parse_order_update_frame(text: &str) -> Result<Vec<KiteTickerOrderUpdate>, BrokerError> {
    let value: Value = serde_json::from_str(text)
        .map_err(|e| BrokerError::InvalidRequest(format!("kite ticker frame not JSON: {e}")))?;
    match value.get("type").and_then(Value::as_str) {
        Some("order") => {
            let data = value.get("data").cloned().unwrap_or(Value::Null);
            let updates: Vec<KiteTickerOrderUpdate> = match data {
                Value::Array(_) => serde_json::from_value(data),
                Value::Object(_) => {
                    serde_json::from_value::<KiteTickerOrderUpdate>(data).map(|u| vec![u])
                }
                _ => Ok(Vec::new()),
            }
            .map_err(|e| BrokerError::InvalidRequest(format!("kite order frame malformed: {e}")))?;
            Ok(updates)
        }
        Some("error") => Err(BrokerError::Transport(format!(
            "kite ticker error frame: {}",
            value
                .get("data")
                .map(|d| d.to_string())
                .unwrap_or_else(|| "unknown".into())
        ))),
        Some(_) => Ok(Vec::new()),
        None => Err(BrokerError::InvalidRequest(
            "kite ticker frame missing `type`".into(),
        )),
    }
}

fn ticker_status_event(status: &str) -> Option<OrderStatus> {
    crate::mapping::ticker_status_event(status)
}

fn ticker_instrument(update: &KiteTickerOrderUpdate) -> Option<InstrumentId> {
    let exchange = crate::mapping::exchange(
        update
            .exchange
            .as_deref()
            .unwrap_or_default()
            .to_uppercase()
            .as_str(),
    );
    InstrumentId::try_new(exchange, update.tradingsymbol.clone().unwrap_or_default()).ok()
}

fn ticker_side(update: &KiteTickerOrderUpdate) -> OrderSide {
    crate::mapping::order_side(
        update
            .transaction_type
            .as_deref()
            .unwrap_or_default()
            .to_uppercase()
            .as_str(),
    )
}

fn ticker_timestamp(update: &KiteTickerOrderUpdate) -> chrono::DateTime<Utc> {
    (update
        .exchange_timestamp
        .as_deref()
        .or(update.timestamp.as_deref())
        .and_then(wire::parse_broker_ist_datetime))
    .unwrap_or_else(Utc::now)
}

fn ticker_price_of(update: &KiteTickerOrderUpdate) -> Option<Price> {
    let avg = update
        .average_price
        .as_ref()
        .and_then(wire::price_from_json)
        .filter(|p| !p.value().is_zero());
    avg.or_else(|| {
        update
            .price
            .as_ref()
            .and_then(wire::price_from_json)
            .filter(|p| !p.value().is_zero())
    })
}

/// Kite Ticker order-feed [`ExecutionStream`].
///
/// Consumes text frames pushed by any transport (see [`spawn_order_updates`]
/// for the production WebSocket connector). Fill events carry the *delta* of
/// cumulative `filled_quantity` between consecutive updates, so OMS
/// aggregation across partial fills stays correct.
pub struct KiteTickerOrderStream {
    frame_rx: mpsc::Receiver<String>,
    pending: VecDeque<BrokerExecutionEvent>,
    fills: HashMap<String, u64>,
    correlation: Option<(Arc<dyn OrderCorrelationStore>, String)>,
    reconnected: Arc<AtomicBool>,
}

impl KiteTickerOrderStream {
    /// Stream fed by text frames from a bounded channel.
    pub fn new(frame_rx: mpsc::Receiver<String>) -> Self {
        Self {
            frame_rx,
            pending: VecDeque::new(),
            fills: HashMap::new(),
            correlation: None,
            reconnected: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Attach a correlation store used to resolve broker order ids to client
    /// order ids (`account` namespaces the keys). Orders unknown to the store
    /// are attributed from an exact-UUID order tag when present; otherwise they
    /// surface as `BrokerExecutionEvent::Unmatched`.
    pub fn with_correlation_store(
        mut self,
        store: Arc<dyn OrderCorrelationStore>,
        account: impl Into<String>,
    ) -> Self {
        self.correlation = Some((store, account.into()));
        self
    }

    /// Shared flag set to `true` on every reconnect after the first connect.
    pub fn reconnect_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.reconnected)
    }

    fn resolve_client_order_id(&self, order_id: &str, tag: Option<&str>) -> Option<uuid::Uuid> {
        let tagged = tag
            .and_then(DecodedOrderTag::decode)
            .and_then(|decoded| decoded.exact_uuid());
        let Some((store, account)) = &self.correlation else {
            return tagged;
        };
        let key = CorrelationKey::new(account.clone(), order_id.to_string());
        match store.resolve(&key) {
            Ok(Some(id)) => return Some(id),
            Ok(None) => {}
            Err(err) => tracing::warn!(%err, order_id, "order correlation resolve failed"),
        }
        let id = tagged?;
        if let Err(err) = store.record(&key, id) {
            tracing::warn!(%err, order_id, "order correlation record failed");
        }
        Some(id)
    }

    fn forget_order(&mut self, order_id: &str) {
        self.fills.remove(order_id);
        if let Some((store, account)) = &self.correlation {
            let key = CorrelationKey::new(account.clone(), order_id.to_string());
            if let Err(err) = store.remove(&key) {
                tracing::warn!(%err, order_id, "order correlation remove failed");
            }
        }
    }

    fn dispatch(&mut self, update: KiteTickerOrderUpdate) -> Option<BrokerExecutionEvent> {
        let status_upper = update.status.to_uppercase();
        if let Some(st) = ticker_status_event(&status_upper) {
            let Some(client_order_id) =
                self.resolve_client_order_id(&update.order_id, update.tag.as_deref())
            else {
                let cumulative = update
                    .filled_quantity
                    .as_ref()
                    .and_then(wire::integer_from_json)
                    .unwrap_or(0)
                    .max(0) as u64;
                return Some(BrokerExecutionEvent::Unmatched(UnmatchedOrderUpdate {
                    order_id: update.order_id.clone(),
                    tag: update.tag.clone(),
                    status: st,
                    cumulative_filled: Quantity::from_u64(cumulative),
                    reason: UnmatchedReason::UnknownOrder,
                    timestamp: ticker_timestamp(&update),
                }));
            };
            return Some(BrokerExecutionEvent::OrderAck(OrderAck {
                order_id: update.order_id.clone(),
                client_order_id: client_order_id.into(),
                exchange_order_id: update.exchange_order_id.clone(),
                status: st,
                timestamp: ticker_timestamp(&update),
                correlation_id: None,
                client_id: None,
                trace_context: None,
            }));
        }
        match status_upper.as_str() {
            "COMPLETE" | "UPDATE" => {
                let filled = update
                    .filled_quantity
                    .as_ref()
                    .and_then(wire::integer_from_json)
                    .unwrap_or(0)
                    .max(0) as u64;
                let prev = self
                    .fills
                    .insert(update.order_id.clone(), filled)
                    .unwrap_or(0);
                if status_upper == "COMPLETE" {
                    // Terminal: drop the delta tracker; a replayed COMPLETE
                    // re-emits the same fill id, deduped downstream.
                    self.fills.remove(&update.order_id);
                }
                if filled <= prev {
                    return None;
                }
                let Some(client_order_id) =
                    self.resolve_client_order_id(&update.order_id, update.tag.as_deref())
                else {
                    let status = if status_upper == "COMPLETE" {
                        OrderStatus::Filled
                    } else {
                        OrderStatus::PartiallyFilled
                    };
                    return Some(BrokerExecutionEvent::Unmatched(UnmatchedOrderUpdate {
                        order_id: update.order_id.clone(),
                        tag: update.tag.clone(),
                        status,
                        cumulative_filled: Quantity::from_u64(filled),
                        reason: UnmatchedReason::UnknownOrder,
                        timestamp: ticker_timestamp(&update),
                    }));
                };
                if status_upper == "COMPLETE" {
                    self.forget_order(&update.order_id);
                }
                let Some(price) = ticker_price_of(&update) else {
                    tracing::warn!(order_id = %update.order_id, "ticker fill has no average or limit price; dropping malformed update");
                    return None;
                };
                Some(BrokerExecutionEvent::Fill(FillReport {
                    fill_id: format!("{}:{filled}", update.order_id),
                    order_id: update.order_id.clone(),
                    client_order_id: client_order_id.into(),
                    instrument: ticker_instrument(&update)?,
                    side: ticker_side(&update),
                    price,
                    quantity: Quantity::from_u64(filled - prev),
                    algo_id: update.tag.clone().unwrap_or_default().into(),
                    timestamp: ticker_timestamp(&update),
                    correlation_id: None,
                    client_id: None,
                    account_id: None,
                    fee: Money::zero_inr(),
                    fee_breakdown: None,
                    trace_context: None,
                    // Product from the broker update; Delivery when absent (core plan 0009).
                    product: update
                        .product
                        .as_deref()
                        .and_then(
                            <tantra_core::Product as tantra_exec_core::ProductCodes>::from_zerodha,
                        )
                        .unwrap_or(tantra_core::Product::Delivery),
                }))
            }
            "REJECTED" => {
                self.forget_order(&update.order_id);
                Some(BrokerExecutionEvent::OrderRejected {
                    order_id: Some(update.order_id.clone()),
                    reason: update
                        .status_message
                        .clone()
                        .unwrap_or_else(|| "rejected by broker".into()),
                })
            }
            "CANCELLED" | "AMO CANCELLED" => {
                self.forget_order(&update.order_id);
                Some(BrokerExecutionEvent::OrderCancelled {
                    order_id: update.order_id.clone(),
                    reason: update.status_message.clone(),
                })
            }
            _ => None,
        }
    }
}

#[async_trait]
impl ExecutionStream for KiteTickerOrderStream {
    fn take_reconnected(&mut self) -> bool {
        self.reconnected.swap(false, Ordering::AcqRel)
    }

    fn seed_cumulative_fill(&mut self, order_id: &str, cumulative_filled: Quantity) {
        let Some(value) = cumulative_filled.value().to_u64() else {
            return;
        };
        let entry = self.fills.entry(order_id.to_string()).or_insert(0);
        *entry = (*entry).max(value);
    }

    async fn next_event(&mut self) -> Result<BrokerExecutionEvent, BrokerError> {
        loop {
            if let Some(event) = self.pending.pop_front() {
                return Ok(event);
            }
            let frame = self
                .frame_rx
                .recv()
                .await
                .ok_or_else(|| BrokerError::Transport("kite ticker stream closed".into()))?;
            let started = Instant::now();
            let updates = parse_order_update_frame(&frame)?;
            for update in updates {
                let ws_span = tracing::info_span!(
                    "broker_websocket_event",
                    broker = "zerodha",
                    order_id = %update.order_id,
                    status = %update.status,
                );
                let _guard = ws_span.enter();
                if let Some(event) = self.dispatch(update) {
                    self.pending.push_back(event);
                }
            }
            tantra_exec_core::telemetry::record_websocket_latency("zerodha", started.elapsed());
        }
    }
}

/// Ticker WebSocket connection behaviour knobs.
#[derive(Debug, Clone)]
pub struct TickerConnectConfig {
    /// WebSocket URL root (defaults to [`TICKER_WS_URL`]).
    pub ws_url: String,
    /// Connection attempts per epoch (each epoch spans one successful
    /// connect + full lifetime; a retry epoch begins on disconnect).
    pub max_attempts: u32,
    /// Initial reconnect delay (doubles up to [`max_backoff`]).
    pub backoff: Duration,
    /// Reconnect delay cap.
    pub max_backoff: Duration,
    /// Application-level ping interval. Kite Ticker drops idle connections;
    /// the connector pings the server on this cadence.
    pub keepalive: Duration,
}

impl Default for TickerConnectConfig {
    fn default() -> Self {
        Self {
            ws_url: TICKER_WS_URL.to_string(),
            max_attempts: 8,
            backoff: Duration::from_secs(2),
            max_backoff: Duration::from_secs(30),
            keepalive: Duration::from_secs(5),
        }
    }
}

/// Connect to Kite Ticker for order updates and spawn the read loop.
pub async fn spawn_order_updates(
    api_key: &str,
    access_token: &str,
) -> Result<KiteTickerOrderStream, BrokerError> {
    spawn_order_updates_with(api_key, access_token, TickerConnectConfig::default()).await
}

/// Same as [`spawn_order_updates`] with explicit connection knobs.
pub async fn spawn_order_updates_with(
    api_key: &str,
    access_token: &str,
    config: TickerConnectConfig,
) -> Result<KiteTickerOrderStream, BrokerError> {
    let provider: Arc<dyn TokenProvider> = Arc::new(StaticTokenProvider::new(access_token));
    spawn_order_updates_with_provider(api_key, provider, config).await
}

/// Connect to Kite Ticker fetching a fresh session token from `token_provider`
/// on every initial attempt and reconnect epoch, over a bounded frame channel.
pub async fn spawn_order_updates_with_provider(
    api_key: &str,
    token_provider: Arc<dyn TokenProvider>,
    config: TickerConnectConfig,
) -> Result<KiteTickerOrderStream, BrokerError> {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;

    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let reconnected = Arc::new(AtomicBool::new(false));
    let reconnected_task = Arc::clone(&reconnected);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<Result<(), BrokerError>>();

    let api_key = api_key.to_string();
    tokio::spawn(async move {
        let mut delay = config.backoff;
        let mut ready = Some(ready_tx);
        let mut last_err: Option<BrokerError> = None;

        for attempt in 1..=config.max_attempts {
            let tokens = match token_provider.current().await {
                Ok(t) => t,
                Err(err) => {
                    let msg = format!("kite ticker token fetch failed: {err}");
                    last_err = Some(BrokerError::Auth(msg.clone()));
                    if attempt == config.max_attempts
                        && let Some(ready) = ready.take()
                    {
                        let _ = ready.send(Err(BrokerError::Auth(msg)));
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(config.max_backoff);
                    continue;
                }
            };
            // Kite requires a unique connection id; reuse is rejected.
            let uid = uuid::Uuid::new_v4().simple().to_string();
            let sep = if config.ws_url.contains('?') {
                '&'
            } else {
                '?'
            };
            let url = format!(
                "{}{sep}api_key={api_key}&access_token={}&uid={uid}",
                config.ws_url,
                tokens.access_token.expose_secret()
            );
            let socket = match tokio_tungstenite::connect_async(&url).await {
                Ok((ws, _)) => ws,
                Err(err) => {
                    let is_auth_reject = matches!(
                        &err,
                        tokio_tungstenite::tungstenite::Error::Http(resp)
                            if resp.status().as_u16() == 401 || resp.status().as_u16() == 403
                    );
                    if is_auth_reject {
                        token_provider.invalidate().await;
                    }
                    let sanitized = redact_ws_query_secrets(&err.to_string());
                    let make_err = || {
                        if is_auth_reject {
                            BrokerError::Auth(format!("kite ticker auth rejected: {sanitized}"))
                        } else {
                            BrokerError::Transport(format!(
                                "kite ticker connect failed: {sanitized}"
                            ))
                        }
                    };
                    if (!is_auth_reject || attempt == config.max_attempts)
                        && let Some(ready) = ready.take()
                    {
                        let _ = ready.send(Err(make_err()));
                    }
                    last_err = Some(make_err());
                    tracing::warn!(
                        attempt,
                        error = %sanitized,
                        "kite ticker connect failed; retrying in {:?}",
                        delay
                    );
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(config.max_backoff);
                    continue;
                }
            };
            if let Some(ready) = ready.take() {
                let _ = ready.send(Ok(()));
            } else {
                reconnected_task.store(true, Ordering::Release);
            }
            delay = config.backoff;

            let (mut write, mut read) = socket.split();
            let mut keepalive = tokio::time::interval(config.keepalive);
            let mut connected = true;
            while connected {
                tokio::select! {
                    _ = keepalive.tick() => {
                        if write
                            .send(Message::Ping(b"tantra".as_slice().into()))
                            .await
                            .is_err()
                        {
                            connected = false;
                        }
                    }
                    frame = read.next() => {
                        match frame {
                            Some(Ok(Message::Text(text))) => {
                                if tx.send(text.to_string()).await.is_err() {
                                    // Consumer dropped: stop reading, close socket.
                                    connected = false;
                                }
                            }
                            Some(Ok(_)) => {
                                // Binary market-data ticks, Ping/Pong, Close, raw frames — no execution content.
                            }
                            Some(Err(err)) => {
                                let sanitized = redact_ws_query_secrets(&err.to_string());
                                tracing::warn!(error = %sanitized, "kite ticker read error");
                                connected = false;
                            }
                            None => connected = false,
                        }
                    }
                }
            }
            if !connected && attempt < config.max_attempts {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(config.max_backoff);
            }
        }
        if let Some(ready) = ready.take() {
            let _ = ready.send(Err(last_err.unwrap_or_else(|| {
                BrokerError::Transport("kite ticker connect attempts exhausted".into())
            })));
        }
        drop(tx);
    });

    match ready_rx.await {
        Ok(Ok(())) => {
            let mut stream = KiteTickerOrderStream::new(rx);
            stream.reconnected = reconnected;
            Ok(stream)
        }
        Ok(Err(err)) => Err(err),
        Err(_) => Err(BrokerError::Transport("kite ticker connector died".into())),
    }
}
