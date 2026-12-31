//! Angel One SmartStream order-update WebSocket feed.
//!
//! SmartStream (`wss://smartapisocket.angelone.in/smartstream`) pushes JSON
//! order-update frames to the client authenticated with the `feed_token` from
//! the SmartAPI session. This module mirrors the `UpstoxOrderStream` shape:
//! [`AngelOneOrderStream`] is an [`ExecutionStream`] fed by text frames from
//! a bounded channel (testable offline), and [`spawn_order_updates`] /
//! [`spawn_order_updates_with_provider`] drives the live socket with
//! per-reconnect [`TokenProvider`] refresh, backoff, and ping keepalive.
//!
//! Fills are delta-tracked on `filledqty`: a `COMPLETE`/partial-fill frame
//! only emits a [`BrokerExecutionEvent::Fill`] when the cumulative filled
//! quantity has grown, so a partial-then-complete sequence yields two fills.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;
use tokio::sync::mpsc;

use tantra_core::ports::FeeSchedulePort;
use tantra_core::{FillReport, InstrumentId, OrderAck, OrderSide, OrderStatus, Price, Quantity};
use tantra_exec_auth::{StaticTokenProvider, TokenProvider};
use tantra_exec_core::wire;
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, CorrelationKey, DecodedOrderTag, ExecutionStream,
    FillFeeInput, OrderCorrelationStore, UnmatchedOrderUpdate, UnmatchedReason, WireFeeFields,
    resolve_fill_fees,
};

/// Default SmartStream order-update feed endpoint.
pub const ANGEL_WS_URL: &str = "wss://smartapisocket.angelone.in/smartstream";

/// Bounded inbound frame buffer capacity for WS order streams.
pub const WS_FRAME_CHANNEL_CAPACITY: usize = 1024;

/// One order update from the SmartStream feed.
///
/// Field names are the documented camelCase SmartAPI keys; aliases cover the
/// snake_case variants seen in the REST order book.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct AngelOneFeedUpdate {
    #[serde(default, rename = "orderid", alias = "order_id")]
    pub order_id: Option<String>,
    #[serde(default, rename = "tradingsymbol")]
    pub trading_symbol: Option<String>,
    #[serde(default, rename = "symboltoken")]
    pub symbol_token: Option<String>,
    #[serde(default, rename = "exch", alias = "exchange")]
    pub exchange: Option<String>,
    #[serde(default, rename = "transactiontype")]
    pub transaction_type: Option<String>,
    #[serde(default, rename = "ordertype")]
    pub order_type: Option<String>,
    #[serde(default, rename = "producttype")]
    pub product_type: Option<String>,
    #[serde(default)]
    pub quantity: Option<Value>,
    #[serde(default)]
    pub price: Option<Value>,
    #[serde(default, rename = "triggerprice", alias = "trigger_price")]
    pub trigger_price: Option<Value>,
    #[serde(default, rename = "filledqty", alias = "filledquantity")]
    pub filled_quantity: Option<Value>,
    #[serde(default, rename = "averageprice", alias = "average_price")]
    pub average_price: Option<Value>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default, rename = "statusmessage", alias = "status_message")]
    pub status_message: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(
        default,
        rename = "ordergenerationtime",
        alias = "order_generation_time"
    )]
    pub order_generation_time: Option<String>,
    #[serde(default, rename = "updatetime", alias = "update_time")]
    pub update_time: Option<String>,
    /// SEBI algo id carried by the order.
    #[serde(default, rename = "ordertag", alias = "tag")]
    pub order_tag: Option<String>,
    /// Optional fee / brokerage / breakdown fields when present in the payload.
    #[serde(flatten)]
    pub fees: WireFeeFields,
}

/// Parse a SmartStream text frame into order updates.
///
/// Frames carry a single object or an array; an empty frame yields no updates
/// and malformed JSON fails the stream.
pub fn parse_order_feed_frame(text: &str) -> Result<Vec<AngelOneFeedUpdate>, BrokerError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let value: Value = serde_json::from_str(trimmed)
        .map_err(|e| BrokerError::InvalidRequest(format!("angelone feed frame not JSON: {e}")))?;

    match value {
        Value::Array(items) => items
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<AngelOneFeedUpdate>, _>>()
            .map_err(|e| {
                BrokerError::InvalidRequest(format!("angelone feed array element not order: {e}"))
            }),
        Value::Object(_) => {
            let update: AngelOneFeedUpdate = serde_json::from_value(value).map_err(|e| {
                BrokerError::InvalidRequest(format!("angelone feed frame shape: {e}"))
            })?;
            Ok(vec![update])
        }
        _ => Err(BrokerError::InvalidRequest(
            "angelone feed frame must be a JSON object or array".into(),
        )),
    }
}

fn feed_instrument(update: &AngelOneFeedUpdate) -> Option<InstrumentId> {
    let exchange = crate::mapping::exchange(update.exchange.as_deref().unwrap_or_default());
    let symbol = update
        .trading_symbol
        .as_deref()
        .unwrap_or_default()
        .to_uppercase();
    let mut instrument = InstrumentId::try_new(exchange, symbol).ok()?;
    if let Some(token) = update.symbol_token.as_deref() {
        instrument = instrument.with_token(token.to_string());
    }
    Some(instrument)
}

fn feed_side(update: &AngelOneFeedUpdate) -> OrderSide {
    crate::mapping::order_side(update.transaction_type.as_deref().unwrap_or_default())
}

fn feed_timestamp(update: &AngelOneFeedUpdate) -> DateTime<Utc> {
    let raw = update
        .order_generation_time
        .as_deref()
        .or(update.update_time.as_deref());
    let parsed = raw.and_then(|s| {
        wire::parse_broker_ist_datetime(s).or_else(|| {
            // SmartStream sometimes emits a bare time-of-day anchored at the
            // current IST date.
            wire::parse_ist_time_of_day(s, wire::ist_today(Utc::now()))
        })
    });
    parsed.unwrap_or_else(Utc::now)
}

fn feed_fill_price(update: &AngelOneFeedUpdate) -> Option<Price> {
    let average = update
        .average_price
        .as_ref()
        .and_then(wire::price_from_json)
        .filter(|p| !p.value().is_zero());
    average.or_else(|| {
        update
            .price
            .as_ref()
            .and_then(wire::price_from_json)
            .filter(|p| !p.value().is_zero())
    })
}

/// Angel One order-feed [`ExecutionStream`].
///
/// Delta-tracks cumulative `filled_quantity` exactly like the Upstox/Zerodha
/// streams, and supports injectable broker-order-id → client-correlation
/// resolution over a bounded channel.
pub struct AngelOneOrderStream {
    frame_rx: mpsc::Receiver<String>,
    pending: VecDeque<BrokerExecutionEvent>,
    fills: HashMap<String, u64>,
    /// Last cumulative broker `average_price` per order (for incremental VWAP).
    fill_avgs: HashMap<String, Price>,
    correlation: Option<(Arc<dyn OrderCorrelationStore>, String)>,
    fee_estimator: Option<Arc<dyn FeeSchedulePort>>,
    reconnected: Arc<AtomicBool>,
}

impl AngelOneOrderStream {
    /// Stream fed by text frames from a bounded channel.
    pub fn new(frame_rx: mpsc::Receiver<String>) -> Self {
        Self {
            frame_rx,
            pending: VecDeque::new(),
            fills: HashMap::new(),
            fill_avgs: HashMap::new(),
            correlation: None,
            fee_estimator: None,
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

    /// Attach an optional statutory [`FeeSchedulePort`] used when feed updates
    /// omit itemized or total fees.
    #[must_use]
    pub fn with_fee_estimator(mut self, estimator: Arc<dyn FeeSchedulePort>) -> Self {
        self.fee_estimator = Some(estimator);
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
        self.fill_avgs.remove(order_id);
        if let Some((store, account)) = &self.correlation {
            let key = CorrelationKey::new(account.clone(), order_id.to_string());
            if let Err(err) = store.remove(&key) {
                tracing::warn!(%err, order_id, "order correlation remove failed");
            }
        }
    }

    fn dispatch(&mut self, update: AngelOneFeedUpdate) -> Option<BrokerExecutionEvent> {
        let order_id = update.order_id.clone().unwrap_or_default();
        if order_id.is_empty() {
            return None;
        }
        let status = update.status.as_deref().unwrap_or_default().to_uppercase();
        match status.as_str() {
            "OPEN" | "TRIGGER PENDING" | "PENDING" | "NEW" | "PUT ORDER REQ RECEIVED" => {
                let tag = update.order_tag.as_deref();
                let Some(client_order_id) = self.resolve_client_order_id(&order_id, tag) else {
                    let cumulative = update
                        .filled_quantity
                        .as_ref()
                        .and_then(wire::integer_from_json)
                        .unwrap_or(0)
                        .max(0) as u64;
                    return Some(BrokerExecutionEvent::Unmatched(UnmatchedOrderUpdate {
                        order_id,
                        tag: update.order_tag.clone(),
                        status: crate::mapping::order_status(&status),
                        cumulative_filled: Quantity::from_u64(cumulative),
                        reason: UnmatchedReason::UnknownOrder,
                        timestamp: feed_timestamp(&update),
                    }));
                };
                Some(BrokerExecutionEvent::OrderAck(OrderAck {
                    order_id,
                    client_order_id: client_order_id.into(),
                    exchange_order_id: None,
                    status: crate::mapping::order_status(&status),
                    timestamp: feed_timestamp(&update),
                    correlation_id: None,
                    client_id: None,
                    trace_context: None,
                }))
            }
            "COMPLETE" | "PARTIAL FILL" | "PARTIAL_FILL" => {
                let filled = update
                    .filled_quantity
                    .as_ref()
                    .and_then(wire::integer_from_json)
                    .unwrap_or(0)
                    .max(0) as u64;
                let previous = self.fills.insert(order_id.clone(), filled).unwrap_or(0);
                let cum_price = feed_fill_price(&update);
                let prev_avg = match cum_price {
                    Some(p) => self.fill_avgs.insert(order_id.clone(), p),
                    None => self.fill_avgs.get(&order_id).copied(),
                };
                if status == "COMPLETE" {
                    // Terminal: drop the delta tracker; a replayed COMPLETE
                    // re-emits the same fill id, deduped downstream.
                    self.fills.remove(&order_id);
                    self.fill_avgs.remove(&order_id);
                }
                if filled <= previous {
                    return None;
                }
                let tag = update.order_tag.as_deref();
                let Some(client_order_id) = self.resolve_client_order_id(&order_id, tag) else {
                    let status = if status == "COMPLETE" {
                        OrderStatus::Filled
                    } else {
                        OrderStatus::PartiallyFilled
                    };
                    return Some(BrokerExecutionEvent::Unmatched(UnmatchedOrderUpdate {
                        order_id,
                        tag: update.order_tag.clone(),
                        status,
                        cumulative_filled: Quantity::from_u64(filled),
                        reason: UnmatchedReason::UnknownOrder,
                        timestamp: feed_timestamp(&update),
                    }));
                };
                if status == "COMPLETE" {
                    self.forget_order(&order_id);
                }
                let Some(cum_price) = cum_price else {
                    tracing::warn!(order_id = %order_id, "feed fill has no average or limit price; dropping malformed update");
                    return None;
                };
                let Some(price) =
                    tantra_exec_core::incremental_fill_price(previous, prev_avg, filled, cum_price)
                else {
                    tracing::warn!(order_id = %order_id, "feed fill has inconsistent cumulative average; dropping update");
                    return None;
                };
                let instrument = feed_instrument(&update)?;
                let side = feed_side(&update);
                let quantity = Quantity::from_u64(filled - previous);
                // Product from the broker update; Delivery when absent (core plan 0009).
                let product = update
                    .product_type
                    .as_deref()
                    .and_then(
                        <tantra_core::Product as tantra_exec_core::ProductCodes>::from_angelone,
                    )
                    .unwrap_or(tantra_core::Product::Delivery);
                let (broker_fee, broker_breakdown) = update.fees.resolve();
                let (fee, fee_breakdown) = resolve_fill_fees(FillFeeInput {
                    broker_fee,
                    broker_breakdown,
                    estimator: self.fee_estimator.as_deref(),
                    instrument: &instrument,
                    side,
                    price,
                    quantity,
                    product,
                });
                Some(BrokerExecutionEvent::Fill(FillReport {
                    fill_id: format!("{order_id}:{filled}"),
                    order_id,
                    client_order_id: client_order_id.into(),
                    instrument,
                    side,
                    price,
                    quantity,
                    algo_id: update.order_tag.clone().unwrap_or_default().into(),
                    timestamp: feed_timestamp(&update),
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
                self.forget_order(&order_id);
                Some(BrokerExecutionEvent::OrderRejected {
                    order_id: Some(order_id),
                    reason: update
                        .status_message
                        .clone()
                        .or(update.message.clone())
                        .unwrap_or_else(|| "rejected by broker".into()),
                })
            }
            "CANCELLED" | "CANCELED" => {
                self.forget_order(&order_id);
                Some(BrokerExecutionEvent::OrderCancelled {
                    order_id,
                    reason: update.status_message.clone().or(update.message.clone()),
                })
            }
            _ => None,
        }
    }
}

#[async_trait]
impl ExecutionStream for AngelOneOrderStream {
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
                .ok_or_else(|| BrokerError::Transport("angelone feed stream closed".into()))?;
            let started = Instant::now();
            let updates = parse_order_feed_frame(&frame)?;
            for update in updates {
                let ws_span = tracing::info_span!(
                    "broker_websocket_event",
                    broker = "angelone",
                    order_id = %update.order_id.as_deref().unwrap_or(""),
                    status = %update.status.as_deref().unwrap_or(""),
                );
                let _guard = ws_span.enter();
                if let Some(event) = self.dispatch(update) {
                    self.pending.push_back(event);
                }
            }
            tantra_exec_core::telemetry::record_websocket_latency("angelone", started.elapsed());
        }
    }
}

/// Feed connection behaviour knobs.
#[derive(Debug, Clone)]
pub struct FeedConnectConfig {
    /// WebSocket URL root (defaults to [`ANGEL_WS_URL`]).
    pub ws_url: String,
    /// SmartAPI `feed_token` (Authorization: Bearer …) on the handshake when not using a provider.
    pub feed_token: tantra_core::SecretString,
    /// Max reconnect attempts per epoch.
    pub max_attempts: u32,
    /// Initial reconnect delay (doubles up to `max_backoff`).
    pub backoff: Duration,
    /// Reconnect delay cap.
    pub max_backoff: Duration,
    /// Application-level ping interval.
    pub keepalive: Duration,
}

impl Default for FeedConnectConfig {
    fn default() -> Self {
        Self {
            ws_url: ANGEL_WS_URL.to_string(),
            feed_token: tantra_core::SecretString::new(""),
            max_attempts: 8,
            backoff: Duration::from_secs(2),
            max_backoff: Duration::from_secs(30),
            keepalive: Duration::from_secs(5),
        }
    }
}

impl FeedConnectConfig {
    /// Config with production defaults for the given feed token.
    pub fn new(feed_token: impl Into<String>) -> Self {
        Self {
            feed_token: tantra_core::SecretString::new(feed_token),
            ..Self::default()
        }
    }
}

/// Connect to the Angel One SmartStream order feed and spawn the read loop.
pub async fn spawn_order_updates(feed_token: &str) -> Result<AngelOneOrderStream, BrokerError> {
    spawn_order_updates_with(FeedConnectConfig::new(feed_token)).await
}

/// Same as [`spawn_order_updates`] with explicit connection knobs.
pub async fn spawn_order_updates_with(
    config: FeedConnectConfig,
) -> Result<AngelOneOrderStream, BrokerError> {
    let provider: Arc<dyn TokenProvider> =
        Arc::new(StaticTokenProvider::new(config.feed_token.expose_secret()));
    spawn_order_updates_with_provider(provider, config).await
}

/// Connect to SmartStream fetching fresh session tokens from `token_provider`
/// (using `feed_token` when present, falling back to `access_token`) on every
/// connect attempt and reconnect epoch over a bounded frame channel.
pub async fn spawn_order_updates_with_provider(
    token_provider: Arc<dyn TokenProvider>,
    config: FeedConnectConfig,
) -> Result<AngelOneOrderStream, BrokerError> {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::http::header::AUTHORIZATION as WS_AUTH;

    let (tx, rx) = mpsc::channel::<String>(WS_FRAME_CHANNEL_CAPACITY);
    let reconnected = Arc::new(AtomicBool::new(false));
    let reconnected_task = Arc::clone(&reconnected);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<Result<(), BrokerError>>();

    tokio::spawn(async move {
        let mut delay = config.backoff;
        let mut ready = Some(ready_tx);
        let mut last_err: Option<BrokerError> = None;

        for attempt in 1..=config.max_attempts {
            let tokens = match token_provider.current().await {
                Ok(t) => t,
                Err(err) => {
                    let msg = format!("angelone feed token fetch failed: {err}");
                    if attempt == config.max_attempts
                        && let Some(ready) = ready.take()
                    {
                        let _ = ready.send(Err(BrokerError::Auth(msg)));
                    } else {
                        last_err = Some(BrokerError::Auth(msg));
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(config.max_backoff);
                    continue;
                }
            };
            let feed_tok = tokens
                .feed_token
                .as_ref()
                .unwrap_or(&tokens.access_token)
                .expose_secret()
                .to_string();

            let connect = || async {
                let mut request = config.ws_url.as_str().into_client_request().map_err(|e| {
                    BrokerError::Transport(format!("angelone feed request build: {e}"))
                })?;
                request.headers_mut().insert(
                    WS_AUTH,
                    format!("Bearer {feed_tok}").parse().map_err(|e| {
                        BrokerError::Auth(format!("angelone feed auth header: {e}"))
                    })?,
                );
                match tokio_tungstenite::connect_async(request).await {
                    Ok((ws, _)) => Ok(ws),
                    Err(tokio_tungstenite::tungstenite::Error::Http(resp))
                        if resp.status().as_u16() == 401 || resp.status().as_u16() == 403 =>
                    {
                        token_provider.invalidate().await;
                        Err(BrokerError::Auth(format!(
                            "angelone feed auth rejected: HTTP {}",
                            resp.status()
                        )))
                    }
                    Err(err) => Err(BrokerError::Transport(format!(
                        "angelone feed connect failed: {err}"
                    ))),
                }
            };
            let socket = match connect().await {
                Ok(socket) => socket,
                Err(err) => {
                    let is_auth = matches!(err, BrokerError::Auth(_));
                    tracing::warn!(
                        attempt,
                        "angelone feed connect failed; retrying in {:?}",
                        delay
                    );
                    if (!is_auth || attempt == config.max_attempts)
                        && let Some(ready) = ready.take()
                    {
                        let _ = ready.send(Err(err));
                    } else {
                        last_err = Some(err);
                    }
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
                        if write.send(Message::Ping(b"tantra".as_slice().into())).await.is_err() {
                            connected = false;
                        }
                    }
                    frame = read.next() => {
                        match frame {
                            Some(Ok(Message::Text(text))) => {
                                if tx.send(text.to_string()).await.is_err() {
                                    connected = false;
                                }
                            }
                            Some(Ok(_)) => {
                                // Binary market-tick frames carry no order content.
                            }
                            Some(Err(err)) => {
                                tracing::warn!(%err, "angelone feed read error");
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
                BrokerError::Transport("angelone feed connect attempts exhausted".into())
            })));
        }
        drop(tx);
    });

    match ready_rx.await {
        Ok(Ok(())) => {
            let mut stream = AngelOneOrderStream::new(rx);
            stream.reconnected = reconnected;
            Ok(stream)
        }
        Ok(Err(err)) => Err(err),
        Err(_) => Err(BrokerError::Transport(
            "angelone feed connector died".into(),
        )),
    }
}
