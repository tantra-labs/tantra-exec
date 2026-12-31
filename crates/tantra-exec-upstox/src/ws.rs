//! Upstox portfolio RSS WebSocket order feed (`/v2/feed/portfolio-stream-feed`).
//!
//! The feed pushes JSON order-update objects (`update_type: "order"`) with
//! float-typed prices on the wire; decoding keeps values exact through
//! serde_json's shortest textual round-trip. A live connector handles the
//! documented authorization redirect: the handshake responds `302` with a
//! `Location` header pointing at the dedicated feed host, which is followed
//! manually (max hops bounded).
//!
//! <https://upstox.com/developer/api-documentation/get-portfolio-stream-feed/>

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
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

/// Default portfolio-stream-feed endpoint (base host carries the redirect).
pub const UPSTOX_WS_URL: &str = "wss://ws.upstox.com/v2/feed/portfolio-stream-feed";

/// Bounded inbound frame buffer capacity for WS order streams.
pub const WS_FRAME_CHANNEL_CAPACITY: usize = 1024;

/// One order update from the portfolio-stream feed.
#[derive(Debug, Clone, serde::Deserialize)]
pub struct UpstoxFeedUpdate {
    /// "order" (stream defaults to order updates only)
    #[serde(default)]
    pub update_type: Option<String>,
    #[serde(default)]
    pub user_id: Option<String>,
    #[serde(default)]
    pub exchange: Option<String>,
    /// `NSE_EQ|INE...` instrument key
    #[serde(default)]
    pub instrument_token: Option<String>,
    #[serde(default, alias = "trading_symbol")]
    pub tradingsymbol: Option<String>,
    /// isin when present
    #[serde(default)]
    pub isin: Option<String>,
    #[serde(default)]
    pub product: Option<String>,
    #[serde(default)]
    pub order_type: Option<String>,
    #[serde(default)]
    pub average_price: Option<Value>,
    #[serde(default)]
    pub price: Option<Value>,
    #[serde(default)]
    pub trigger_price: Option<Value>,
    #[serde(default)]
    pub quantity: Option<Value>,
    #[serde(default)]
    pub disclosed_quantity: Option<Value>,
    #[serde(default)]
    pub filled_quantity: Option<Value>,
    #[serde(default)]
    pub transaction_type: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub is_amo: Option<bool>,
    #[serde(default)]
    pub variety: Option<String>,
    /// SEBI tag (our algo_id)
    #[serde(default)]
    pub tag: Option<String>,
    /// Naive IST wall clock: "2024-02-21 14:40:02"
    #[serde(default)]
    pub exchange_timestamp: Option<String>,
    #[serde(default)]
    pub status_message: Option<String>,
    #[serde(default)]
    pub order_id: Option<String>,
    #[serde(default)]
    pub order_request_id: Option<String>,
    #[serde(default)]
    pub parent_order_id: Option<String>,
    /// Optional fee / brokerage / breakdown fields when present in the payload.
    #[serde(flatten)]
    pub fees: WireFeeFields,
}

/// Parse a portfolio-stream text frame into order updates.
///
/// Frames carry a single object; unknown `update_type`s yield an empty vec,
/// malformed JSON fails the stream.
pub fn parse_portfolio_feed_frame(text: &str) -> Result<Vec<UpstoxFeedUpdate>, BrokerError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let value: Value = serde_json::from_str(trimmed)
        .map_err(|e| BrokerError::InvalidRequest(format!("upstox feed frame not JSON: {e}")))?;

    match value {
        Value::Array(items) => {
            let updates = items
                .into_iter()
                .filter(|v| {
                    v.get("update_type")
                        .and_then(Value::as_str)
                        .map(|t| t.eq_ignore_ascii_case("order"))
                        .unwrap_or(true)
                })
                .map(serde_json::from_value)
                .collect::<Result<Vec<UpstoxFeedUpdate>, _>>()
                .map_err(|e| {
                    BrokerError::InvalidRequest(format!("upstox array element not order: {e}"))
                })?;
            Ok(updates)
        }
        Value::Object(_) => {
            let update_type = value.get("update_type").and_then(Value::as_str);
            if let Some(t) = update_type
                && !t.eq_ignore_ascii_case("order")
            {
                return Ok(Vec::new());
            }
            let update: UpstoxFeedUpdate = serde_json::from_value(value).map_err(|e| {
                BrokerError::InvalidRequest(format!("upstox feed frame shape: {e}"))
            })?;
            Ok(vec![update])
        }
        _ => Err(BrokerError::InvalidRequest(
            "upstox feed frame must be JSON object or array".into(),
        )),
    }
}

fn feed_instrument(update: &UpstoxFeedUpdate) -> Option<InstrumentId> {
    let exchange = crate::mapping::exchange(
        update
            .exchange
            .as_deref()
            .or_else(|| {
                update
                    .instrument_token
                    .as_deref()
                    .and_then(|t| t.split('|').next())
            })
            .unwrap_or_default(),
    );
    let raw = update
        .tradingsymbol
        .as_deref()
        .filter(|s| !s.is_empty())
        .or_else(|| update.isin.as_deref().filter(|s| !s.is_empty()))
        .or_else(|| {
            update
                .instrument_token
                .as_deref()
                .and_then(|t| t.split('|').next_back())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_default()
        .to_uppercase();
    let symbol = raw
        .strip_suffix("-EQ")
        .or_else(|| raw.strip_suffix("-BE"))
        .unwrap_or(&raw)
        .to_string();
    InstrumentId::try_new(exchange, symbol).ok()
}

fn feed_side(update: &UpstoxFeedUpdate) -> OrderSide {
    crate::mapping::order_side(update.transaction_type.as_deref().unwrap_or_default())
}

fn feed_timestamp(update: &UpstoxFeedUpdate) -> chrono::DateTime<Utc> {
    (update
        .exchange_timestamp
        .as_deref()
        .and_then(wire::parse_broker_ist_datetime))
    .unwrap_or_else(Utc::now)
}

fn feed_fill_price(update: &UpstoxFeedUpdate) -> Option<Price> {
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

/// Upstox order-feed [`ExecutionStream`].
///
/// Delta-tracks cumulative `filled_quantity` exactly like the Zerodha ticker
/// stream, and supports injectable broker-order-id → client-correlation
/// resolution over a bounded channel.
pub struct UpstoxOrderStream {
    frame_rx: mpsc::Receiver<String>,
    pending: VecDeque<BrokerExecutionEvent>,
    fills: HashMap<String, u64>,
    /// Last cumulative broker `average_price` per order (for incremental VWAP).
    fill_avgs: HashMap<String, Price>,
    correlation: Option<(Arc<dyn OrderCorrelationStore>, String)>,
    fee_estimator: Option<Arc<dyn FeeSchedulePort>>,
    reconnected: Arc<AtomicBool>,
}

impl UpstoxOrderStream {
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

    fn dispatch(&mut self, update: UpstoxFeedUpdate) -> Option<BrokerExecutionEvent> {
        let order_id = update.order_id.clone().unwrap_or_default();
        if order_id.is_empty() {
            return None;
        }
        let status = update.status.as_deref().unwrap_or_default().to_uppercase();
        match status.as_str() {
            "OPEN" | "TRIGGER PENDING" | "NEW" | "PUT ORDER REQ RECEIVED" => {
                let tag = update.tag.as_deref();
                let Some(client_order_id) = self.resolve_client_order_id(&order_id, tag) else {
                    let cumulative = update
                        .filled_quantity
                        .as_ref()
                        .and_then(wire::integer_from_json)
                        .unwrap_or(0)
                        .max(0) as u64;
                    return Some(BrokerExecutionEvent::Unmatched(UnmatchedOrderUpdate {
                        order_id,
                        tag: update.tag.clone(),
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
                let prev = self.fills.insert(order_id.clone(), filled).unwrap_or(0);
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
                if filled <= prev {
                    return None;
                }
                let tag = update.tag.as_deref();
                let Some(client_order_id) = self.resolve_client_order_id(&order_id, tag) else {
                    let status = if status == "COMPLETE" {
                        OrderStatus::Filled
                    } else {
                        OrderStatus::PartiallyFilled
                    };
                    return Some(BrokerExecutionEvent::Unmatched(UnmatchedOrderUpdate {
                        order_id,
                        tag: update.tag.clone(),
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
                    tantra_exec_core::incremental_fill_price(prev, prev_avg, filled, cum_price)
                else {
                    tracing::warn!(order_id = %order_id, "feed fill has inconsistent cumulative average; dropping update");
                    return None;
                };
                let instrument = feed_instrument(&update)?;
                let side = feed_side(&update);
                let quantity = Quantity::from_u64(filled - prev);
                // Product from the feed update; Delivery when absent (core plan 0009).
                let product = update
                    .product
                    .as_deref()
                    .and_then(<tantra_core::Product as tantra_exec_core::ProductCodes>::from_upstox)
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
                    algo_id: update.tag.clone().unwrap_or_default().into(),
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
                        .unwrap_or_else(|| "rejected by broker".into()),
                })
            }
            "CANCELLED" | "AMO CANCELLED" => {
                self.forget_order(&order_id);
                Some(BrokerExecutionEvent::OrderCancelled {
                    order_id,
                    reason: update.status_message.clone(),
                })
            }
            _ => None,
        }
    }
}

#[async_trait]
impl ExecutionStream for UpstoxOrderStream {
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
                .ok_or_else(|| BrokerError::Transport("upstox feed stream closed".into()))?;
            let started = Instant::now();
            let updates = parse_portfolio_feed_frame(&frame)?;
            for update in updates {
                let ws_span = tracing::info_span!(
                    "broker_websocket_event",
                    broker = "upstox",
                    order_id = %update.order_id.as_deref().unwrap_or(""),
                    status = %update.status.as_deref().unwrap_or(""),
                );
                let _guard = ws_span.enter();
                if let Some(event) = self.dispatch(update) {
                    self.pending.push_back(event);
                }
            }
            tantra_exec_core::telemetry::record_websocket_latency("upstox", started.elapsed());
        }
    }
}

/// Feed connection behaviour knobs.
#[derive(Debug, Clone)]
pub struct FeedConnectConfig {
    /// WebSocket URL root (defaults to [`UPSTOX_WS_URL`]).
    pub ws_url: String,
    /// Signed-in JWT token (Authorization: Bearer …) on the handshake when not using a provider.
    pub access_token: tantra_core::SecretString,
    /// Max redirect hops for the dedicated-feed-host handshake redirect.
    pub max_redirect_hops: u32,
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
            ws_url: UPSTOX_WS_URL.to_string(),
            access_token: tantra_core::SecretString::new(""),
            max_redirect_hops: 3,
            max_attempts: 8,
            backoff: Duration::from_secs(2),
            max_backoff: Duration::from_secs(30),
            keepalive: Duration::from_secs(5),
        }
    }
}

impl FeedConnectConfig {
    /// Config with production defaults for the given access token.
    pub fn new(access_token: impl Into<String>) -> Self {
        Self {
            access_token: tantra_core::SecretString::new(access_token),
            ..Self::default()
        }
    }
}

/// Connect to the Upstox portfolio stream and spawn the read loop.
pub async fn spawn_order_updates(access_token: &str) -> Result<UpstoxOrderStream, BrokerError> {
    spawn_order_updates_with(FeedConnectConfig::new(access_token)).await
}

/// Same as [`spawn_order_updates`] with explicit connection knobs.
pub async fn spawn_order_updates_with(
    config: FeedConnectConfig,
) -> Result<UpstoxOrderStream, BrokerError> {
    let provider: Arc<dyn TokenProvider> = Arc::new(StaticTokenProvider::new(
        config.access_token.expose_secret(),
    ));
    spawn_order_updates_with_provider(provider, config).await
}

/// Connect to the Upstox portfolio stream fetching a fresh session token from
/// `token_provider` on every attempt and reconnect epoch, over a bounded frame channel.
pub async fn spawn_order_updates_with_provider(
    token_provider: Arc<dyn TokenProvider>,
    config: FeedConnectConfig,
) -> Result<UpstoxOrderStream, BrokerError> {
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
                    let msg = format!("upstox feed token fetch failed: {err}");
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

            let connect = || async {
                let mut current_url = config.ws_url.clone();
                let mut hops = 0;
                loop {
                    let mut request = current_url.as_str().into_client_request().map_err(|e| {
                        BrokerError::Transport(format!("upstox feed request build: {e}"))
                    })?;
                    request.headers_mut().insert(
                        WS_AUTH,
                        format!("Bearer {}", tokens.access_token.expose_secret())
                            .parse()
                            .map_err(|e| {
                                BrokerError::Auth(format!("upstox feed auth header: {e}"))
                            })?,
                    );
                    match tokio_tungstenite::connect_async(request).await {
                        // Upstox documents a redirect to the dedicated feed host;
                        // tungstenite surfaces it as an HTTP-error handshake.
                        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                            let status = response.status().as_u16();
                            if status == 401 || status == 403 {
                                token_provider.invalidate().await;
                                return Err(BrokerError::Auth(format!(
                                    "upstox feed auth rejected: HTTP {status}"
                                )));
                            }
                            let location = response
                                .headers()
                                .get("Location")
                                .and_then(|v| v.to_str().ok().map(|s| s.to_string()));
                            match location {
                                Some(next) if hops < config.max_redirect_hops => {
                                    hops += 1;
                                    current_url = next;
                                    continue;
                                }
                                Some(_) => {
                                    return Err(BrokerError::Transport(
                                        "upstox feed redirect loop".into(),
                                    ));
                                }
                                None => {
                                    return Err(BrokerError::Transport(format!(
                                        "upstox feed handshake rejected: HTTP {}",
                                        response.status()
                                    )));
                                }
                            }
                        }
                        Err(err) => {
                            return Err(BrokerError::Transport(format!(
                                "upstox feed connect failed: {err}"
                            )));
                        }
                        Ok((ws, _)) => return Ok(ws),
                    }
                }
            };
            let socket = match connect().await {
                Ok(ws) => ws,
                Err(err) => {
                    let is_auth = matches!(err, BrokerError::Auth(_));
                    tracing::warn!(
                        attempt,
                        "upstox feed connect failed; retrying in {:?}",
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
                                // Binary protobuf market ticks / pings carry no
                                // order content on this feed.
                            }
                            Some(Err(err)) => {
                                tracing::warn!(%err, "upstox feed read error");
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
                BrokerError::Transport("upstox feed connect attempts exhausted".into())
            })));
        }
        drop(tx);
    });

    match ready_rx.await {
        Ok(Ok(())) => {
            let mut stream = UpstoxOrderStream::new(rx);
            stream.reconnected = reconnected;
            Ok(stream)
        }
        Ok(Err(err)) => Err(err),
        Err(_) => Err(BrokerError::Transport("upstox feed connector died".into())),
    }
}
