//! Upstox v2 API execution adapter.
//!
//! M2 full surface:
//! - REST: place, modify (read-then-patch semantics), cancel, order book,
//!   short-term positions, funds and margin — envelope-driven with exact
//!   [`rust_decimal::Decimal`] decoding (`price`/`trigger_price` serialize as
//!   exact strings on request axes; broker float responses decode through
//!   serde_json's shortest textual round-trip, never binary artifacts).
//! - Order execution stream over the portfolio RSS WebSocket feed: [`ws`].
//!
//! Order-channel rate limits are enforced by wrapping with
//! [`tantra_exec_core::RateLimitedBroker`] via [`UpstoxExecutor::rate_limited`].

pub mod mapping;
mod ws;

pub use ws::{
    FeedConnectConfig, UPSTOX_WS_URL, UpstoxFeedUpdate, UpstoxOrderStream,
    WS_FRAME_CHANNEL_CAPACITY, parse_portfolio_feed_frame, spawn_order_updates,
    spawn_order_updates_with, spawn_order_updates_with_provider,
};

use async_trait::async_trait;
use chrono::Utc;
use reqwest::Method;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

use tantra_core::{
    CancelRequest, InstrumentId, ModifyRequest, Money, OrderAck, OrderRequest, OrderSide,
    OrderStatus, OrderType, OrderVariety, Quantity, TimeInForce,
};
use tantra_exec_auth::{StaticTokenProvider, TokenProvider};
use tantra_exec_core::ProductCodes;
use tantra_exec_core::decimal::{format_fixed_exact, quantity_to_u32_exact};
use tantra_exec_core::wire;
use tantra_exec_core::{
    BrokerError, BrokerExecutor, BrokerHealth, BrokerMargins, BrokerPosition, DecodedOrderTag,
    InstrumentSpec, OrderSnapshot, PositionSide, Product, RateLimitedBroker, ValidatedOrder,
    resolve_venue_order_id,
};

/// Upstox execution adapter.
pub struct UpstoxExecutor {
    /// Upstox API key
    pub api_key: String,
    /// Initial OAuth Bearer access token (fallback/compatibility field)
    pub access_token: tantra_core::SecretString,
    /// Base URL (configurable for testing)
    pub base_url: String,
    token_provider: Arc<dyn TokenProvider>,
    instrument_specs: HashMap<InstrumentId, InstrumentSpec>,
    client: reqwest::Client,
}

impl std::fmt::Debug for UpstoxExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UpstoxExecutor")
            .field("api_key", &self.api_key)
            .field("access_token", &"[REDACTED]")
            .field("base_url", &self.base_url)
            .finish()
    }
}

impl UpstoxExecutor {
    /// Default Upstox v2 endpoint.
    pub const DEFAULT_BASE_URL: &'static str = "https://api.upstox.com/v2";

    /// Request timeout applied to every REST call.
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

    /// Create a new Upstox execution adapter (default product: `D` delivery).
    pub fn new(api_key: impl Into<String>, access_token: impl Into<String>) -> Self {
        Self::with_base_url(api_key, access_token, Self::DEFAULT_BASE_URL)
    }

    /// Create adapter with custom base URL.
    pub fn with_base_url(
        api_key: impl Into<String>,
        access_token: impl Into<String>,
        base_url: impl Into<String>,
    ) -> Self {
        let tok: String = access_token.into();
        let provider: Arc<dyn TokenProvider> = Arc::new(StaticTokenProvider::new(tok.clone()));
        Self {
            api_key: api_key.into(),
            access_token: tantra_core::SecretString::new(tok),
            base_url: base_url.into(),
            token_provider: provider,
            instrument_specs: HashMap::new(),
            client: tantra_exec_auth::egress::build_http_client(
                &tantra_core::EgressConfig::default(),
                Self::REQUEST_TIMEOUT,
            )
            .expect("reqwest client builds without a TLS backend failure"),
        }
    }

    /// Create adapter wired to a rotating [`TokenProvider`] on the default base URL.
    pub fn with_token_provider(
        api_key: impl Into<String>,
        token_provider: Arc<dyn TokenProvider>,
    ) -> Self {
        Self::with_base_url_and_token_provider(api_key, Self::DEFAULT_BASE_URL, token_provider)
    }

    /// Create adapter wired to a rotating [`TokenProvider`] and custom base URL.
    pub fn with_base_url_and_token_provider(
        api_key: impl Into<String>,
        base_url: impl Into<String>,
        token_provider: Arc<dyn TokenProvider>,
    ) -> Self {
        Self {
            api_key: api_key.into(),
            access_token: tantra_core::SecretString::new(""),
            base_url: base_url.into(),
            token_provider,
            instrument_specs: HashMap::new(),
            client: tantra_exec_auth::egress::build_http_client(
                &tantra_core::EgressConfig::default(),
                Self::REQUEST_TIMEOUT,
            )
            .expect("reqwest client builds without a TLS backend failure"),
        }
    }

    /// Register an explicit [`InstrumentSpec`] (tick size + lot size) for validation.
    pub fn with_instrument_spec(mut self, instrument: InstrumentId, spec: InstrumentSpec) -> Self {
        self.instrument_specs.insert(instrument, spec);
        self
    }

    /// Effective [`InstrumentSpec`] for `instrument`, falling back to exchange defaults.
    pub fn spec_for(&self, instrument: &InstrumentId) -> InstrumentSpec {
        self.instrument_specs
            .get(instrument)
            .copied()
            .unwrap_or_else(|| InstrumentSpec::default_for(instrument))
    }

    /// Override the HTTP request timeout applied to REST calls.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.client = tantra_exec_auth::egress::build_http_client(
            &tantra_core::EgressConfig::default(),
            timeout,
        )
        .expect("reqwest client builds without a TLS backend failure");
        self
    }

    /// Configure outbound egress (`bind_addr`, `proxy_url`, `no_proxy`) for REST calls.
    pub fn with_egress(
        mut self,
        egress: &tantra_core::EgressConfig,
        timeout: Duration,
    ) -> Result<Self, BrokerError> {
        self.client = tantra_exec_auth::egress::build_http_client(egress, timeout)
            .map_err(|e| BrokerError::InvalidRequest(format!("invalid egress config: {e}")))?;
        Ok(self)
    }

    /// Wrap with the Upstox rate-limit preset.
    pub fn rate_limited(self) -> Result<RateLimitedBroker<Self>, BrokerError> {
        RateLimitedBroker::preset(self)
    }

    fn auth_headers_with_token(&self, access_token: &str) -> Result<HeaderMap, BrokerError> {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let auth_val = HeaderValue::from_str(&format!("Bearer {access_token}"))
            .map_err(|e| BrokerError::Auth(format!("invalid token format: {e}")))?;
        headers.insert(AUTHORIZATION, auth_val);
        Ok(headers)
    }

    /// Build the Upstox v2 order placement JSON payload using the default
    /// [`InstrumentSpec`] for the exchange.
    ///
    /// `price` and `trigger_price` serialize as exact strings carrying scale 2
    /// (paise); `quantity` is a validated integral u32. No f64 anywhere.
    pub fn build_order_payload(req: &OrderRequest) -> Result<UpstoxOrderPayload, BrokerError> {
        let spec = InstrumentSpec::default_for(&req.instrument);
        Self::build_order_payload_with_spec(req, &spec)
    }

    /// Build the Upstox v2 order placement JSON payload validated against `spec`.
    pub fn build_order_payload_with_spec(
        req: &OrderRequest,
        spec: &InstrumentSpec,
    ) -> Result<UpstoxOrderPayload, BrokerError> {
        let validated = ValidatedOrder::validate(req.clone(), spec)?;
        Self::build_validated_order_payload(&validated)
    }

    fn build_validated_order_payload(
        validated: &ValidatedOrder,
    ) -> Result<UpstoxOrderPayload, BrokerError> {
        let req = validated.as_request();
        let quantity_int = validated.quantity_u32();

        let (order_type, price, trigger_price) = match req.order_type {
            OrderType::Market => ("MARKET", None, None),
            OrderType::Limit(p) => ("LIMIT", Some(p), None),
            OrderType::StopLoss(p) => ("SL-M", None, Some(p)),
            OrderType::StopLimit { trigger, limit } => ("SL", Some(limit), Some(trigger)),
        };

        let transaction_type = match req.side {
            OrderSide::Buy => "BUY",
            OrderSide::Sell => "SELL",
        };

        let validity = match req.tif {
            TimeInForce::Day => "DAY",
            TimeInForce::Ioc => "IOC",
            TimeInForce::Gtc | TimeInForce::Ttl { .. } => {
                return Err(BrokerError::InvalidRequest(
                    "TimeInForce::Gtc/Ttl is not supported by Upstox v2 regular orders; use Day or Ioc"
                        .into(),
                ));
            }
        };

        let instrument_token = req
            .instrument
            .token()
            .map(str::to_string)
            .unwrap_or_else(|| {
                format!(
                    "{}|{}",
                    upstox_exchange_segment(req.instrument.exchange()),
                    req.instrument.symbol()
                )
            });

        Ok(UpstoxOrderPayload {
            quantity: quantity_int,
            product: req.product.require_token("upstox")?.to_string(),
            validity: validity.to_string(),
            price: match price {
                Some(p) => Some(format_fixed_exact(p.value(), 2)?),
                None => None,
            },
            tag: Some(validated.wire_tag_for_broker("upstox")),
            instrument_token,
            order_type: order_type.to_string(),
            transaction_type: transaction_type.to_string(),
            disclosed_quantity: 0,
            trigger_price: match trigger_price {
                Some(t) => Some(format_fixed_exact(t.value(), 2)?),
                None => None,
            },
            is_amo: false,
            order_id: None,
        })
    }

    /// Send an Upstox v2 request and return the parsed JSON body.
    ///
    /// Envelope `status: "error"` and non-2xx HTTP map through
    /// [`map_upstox_error`]; non-JSON replies (gateway pages) map to Transport.
    async fn request_upstox(
        &self,
        method: Method,
        path: &str,
        json_body: Option<Value>,
    ) -> Result<Value, BrokerError> {
        self.request_upstox_traced(method, path, json_body, None, None)
            .await
    }

    /// Instrumented Upstox request attaching tracing span, W3C `traceparent`,
    /// Prometheus latency metrics, and single-flight auth refresh + one retry.
    async fn request_upstox_traced(
        &self,
        method: Method,
        path: &str,
        json_body: Option<Value>,
        trace_context: Option<&tantra_core::TraceContext>,
        ambiguous_on_io_err: Option<Uuid>,
    ) -> Result<Value, BrokerError> {
        let tokens = self
            .token_provider
            .current()
            .await
            .map_err(|e| BrokerError::Auth(format!("upstox token provider failed: {e}")))?;
        let first_token = tokens.access_token.expose_secret().to_string();

        match self
            .send_upstox_once(
                method.clone(),
                path,
                json_body.clone(),
                trace_context,
                ambiguous_on_io_err,
                &first_token,
            )
            .await
        {
            Err(BrokerError::Auth(first_err)) => {
                match self
                    .token_provider
                    .refresh_after_auth_failure(&first_token)
                    .await
                {
                    Ok(refreshed) => {
                        let next_token = refreshed.access_token.expose_secret().to_string();
                        self.send_upstox_once(
                            method,
                            path,
                            json_body,
                            trace_context,
                            ambiguous_on_io_err,
                            &next_token,
                        )
                        .await
                    }
                    Err(refresh_err) => Err(BrokerError::Auth(format!(
                        "{first_err}; token refresh failed: {refresh_err}"
                    ))),
                }
            }
            other => other,
        }
    }

    async fn send_upstox_once(
        &self,
        method: Method,
        path: &str,
        json_body: Option<Value>,
        trace_context: Option<&tantra_core::TraceContext>,
        ambiguous_on_io_err: Option<Uuid>,
        access_token: &str,
    ) -> Result<Value, BrokerError> {
        let span = tracing::info_span!(
            "broker_http_request",
            broker = "upstox",
            endpoint = path,
            http.method = %method,
            http.status_code = tracing::field::Empty,
        );
        let _guard = span.enter();

        let mut headers = self.auth_headers_with_token(access_token)?;
        if let Some(tc) = trace_context
            && let Ok(val) = HeaderValue::from_str(&tc.to_traceparent())
        {
            headers.insert("traceparent", val);
        }

        let url = format!("{}{}", self.base_url, path);
        let req = self.client.request(method, &url).headers(headers);
        let req = if let Some(body) = json_body {
            req.json(&body)
        } else {
            req
        };
        let started = Instant::now();
        let res = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                let duration = started.elapsed();
                tantra_exec_core::telemetry::record_http_request("upstox", path, 0, duration);
                return Err(classify_send_error(e, ambiguous_on_io_err));
            }
        };
        let status = res.status().as_u16();
        let duration = started.elapsed();
        span.record("http.status_code", status);
        tantra_exec_core::telemetry::record_http_request("upstox", path, status, duration);

        let text = res.text().await.map_err(|e| match ambiguous_on_io_err {
            Some(client_order_id) => BrokerError::OutcomeUnknown {
                client_order_id,
                message: format!("failed to read upstox reply: {e}"),
            },
            None => BrokerError::Transport(format!("failed to read upstox reply: {e}")),
        })?;
        let value: Value = serde_json::from_str(&text).map_err(|_| {
            BrokerError::Transport(format!("non-JSON upstox reply (HTTP {status})"))
        })?;
        if status >= 400 || value.get("status").and_then(Value::as_str) == Some("error") {
            let errors = value
                .get("errors")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            return Err(map_upstox_error(status, &errors));
        }
        Ok(value)
    }

    /// Extract Upstox's `data` member and deserialize into the canonical shape.
    fn upstox_data<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, BrokerError> {
        let data = value.get("data").cloned().unwrap_or(Value::Null);
        serde_json::from_value(data)
            .map_err(|e| BrokerError::Transport(format!("unparseable upstox data: {e}")))
    }

    async fn get_upstox(&self, path: &str) -> Result<Value, BrokerError> {
        self.request_upstox(Method::GET, path, None).await
    }
}

fn classify_send_error(e: reqwest::Error, ambiguous_on_io_err: Option<Uuid>) -> BrokerError {
    if e.is_connect() {
        BrokerError::Transport(e.to_string())
    } else if e.is_builder() {
        BrokerError::InvalidRequest(e.to_string())
    } else if let Some(client_order_id) = ambiguous_on_io_err {
        BrokerError::OutcomeUnknown {
            client_order_id,
            message: e.to_string(),
        }
    } else {
        BrokerError::Transport(e.to_string())
    }
}

/// Canonical exchange → Upstox instrument-key segment.
pub fn upstox_exchange_segment(exchange: tantra_core::Exchange) -> &'static str {
    match exchange {
        tantra_core::Exchange::Nse => "NSE_EQ",
        tantra_core::Exchange::Bse => "BSE_EQ",
        tantra_core::Exchange::Nfo => "NSE_FO",
        tantra_core::Exchange::Cds => "NSE_CDS",
        tantra_core::Exchange::Mcx => "MCX_FO",
    }
}

/// Canonical symbol: Upstox `trading_symbol` strip `-EQ`/`-BE` equity suffixes
/// (documented v2 equity tokens carry the segment suffix).
fn canonical_symbol(tradingsymbol: Option<&str>, isin: Option<&str>) -> String {
    let raw = tradingsymbol
        .filter(|s| !s.is_empty())
        .map(|s| s.to_uppercase())
        .or_else(|| isin.map(|i| i.to_uppercase()))
        .unwrap_or_default();
    raw.strip_suffix("-EQ")
        .or_else(|| raw.strip_suffix("-BE"))
        .map(|s| s.to_string())
        .unwrap_or(raw)
}

/// Map Upstox v2 errors into the canonical [`BrokerError`] taxonomy.
///
/// Upstox surfaces `{"errors":[{"errorCode","errorMessage","errorType"}]}`;
/// known error types carry Authentication/Validation/RateLimit semantics.
pub fn map_upstox_error(status: u16, errors: &[Value]) -> BrokerError {
    let first = errors.first().cloned().unwrap_or(Value::Null);
    let message = first
        .get("errorMessage")
        .and_then(Value::as_str)
        .or_else(|| first.get("message").and_then(Value::as_str))
        .unwrap_or("unknown upstox error")
        .to_string();
    let error_code = first
        .get("errorCode")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_uppercase();
    let error_type = first
        .get("errorType")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_uppercase();

    if status == 429
        || error_code.contains("UPI1001")
        || error_type.contains("RATELIMIT")
        || message.to_uppercase().contains("RATE LIMIT")
    {
        return BrokerError::RateLimited(message);
    }
    if status == 401
        || status == 403
        || error_code == "UDC1002"
        || error_type.contains("AUTHENTICATION")
        || message.to_uppercase().contains("ACCESS TOKEN")
        || message.to_uppercase().contains("SESSION EXPIRED")
    {
        return BrokerError::Auth(message);
    }
    if error_type.contains("INVALID")
        || error_code.starts_with("UDI")
        || error_code.contains("UDAPI100050")
    {
        return BrokerError::InvalidRequest(message);
    }
    if status == 503 || error_code.contains("503") || error_type.contains("UNAVAILABLE") {
        return BrokerError::Transport(message);
    }
    BrokerError::Rejected(message)
}

/// Upstox v2 order placement JSON request (exact decimal strings).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct UpstoxOrderPayload {
    pub quantity: u32,
    pub product: String,
    pub validity: String,
    /// Exact decimal price, e.g. "3800.00" (None for market orders).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    pub instrument_token: String,
    pub order_type: String,
    pub transaction_type: String,
    pub disclosed_quantity: u32,
    /// Exact decimal trigger price (None for non-stop orders).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trigger_price: Option<String>,
    pub is_amo: bool,
    /// Order to modify (modify requests only).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
}

fn status_of(order: &UpstoxOrderWire) -> OrderStatus {
    mapping::order_status(&order.status)
}

fn side_of(order: &UpstoxOrderWire) -> OrderSide {
    mapping::order_side(order.transaction_type.as_deref().unwrap_or_default())
}

fn order_type_of(order: &UpstoxOrderWire) -> Result<OrderType, BrokerError> {
    mapping::order_type(
        order.order_type.as_deref().unwrap_or_default(),
        order.price.clone(),
        order.trigger_price.clone(),
    )
}

fn instrument_of(
    exchange_text: Option<&str>,
    token: Option<&str>,
    tradingsymbol: Option<&str>,
    isin: Option<&str>,
) -> Result<InstrumentId, BrokerError> {
    let exchange = mapping::exchange(
        token
            .unwrap_or_default()
            .split('|')
            .next()
            .filter(|seg| !seg.is_empty())
            .unwrap_or_else(|| exchange_text.unwrap_or_default()),
    );
    let mut symbol = canonical_symbol(tradingsymbol, isin);
    if symbol.is_empty()
        && let Some(fallback) = token
            .and_then(|t| t.split('|').next_back())
            .filter(|seg| !seg.is_empty())
    {
        symbol = fallback.to_uppercase();
    }
    InstrumentId::try_new(exchange, symbol)
        .map_err(|e| BrokerError::Transport(format!("invalid upstox instrument: {e}")))
}

#[derive(Debug, serde::Deserialize)]
struct UserProfile {
    user_id: String,
}

#[derive(Debug, serde::Deserialize)]
struct OrderIdData {
    order_id: String,
}

#[derive(Debug, serde::Deserialize)]
struct OrderHistoryEntry {
    status: String,
}

/// Upstox order-book wire record (numeric legs stay on the wire and decode
/// exactly via [`wire`]).
#[derive(Debug, Clone, serde::Deserialize)]
struct UpstoxOrderWire {
    #[serde(default)]
    average_price: Option<Value>,
    order_id: String,
    #[serde(default)]
    exchange_order_id: Option<String>,
    #[serde(default)]
    exchange: Option<String>,
    #[serde(default, alias = "tradingsymbol", alias = "trading_symbol")]
    tradingsymbol: Option<String>,
    #[serde(default, alias = "isin")]
    instrument_isin: Option<String>,
    #[serde(default)]
    instrument_token: Option<String>,
    #[serde(default)]
    transaction_type: Option<String>,
    #[serde(default)]
    product: Option<String>,
    #[serde(default)]
    order_type: Option<String>,
    #[serde(default)]
    status: String,
    #[serde(default)]
    quantity: Option<Value>,
    #[serde(default)]
    filled_quantity: Option<Value>,
    #[serde(default)]
    price: Option<Value>,
    #[serde(default)]
    trigger_price: Option<Value>,
    #[serde(default)]
    validity: Option<String>,
    #[serde(default)]
    tag: Option<String>,
    #[serde(default)]
    exchange_timestamp: Option<String>,
}

/// Upstox short-term-position wire record.
#[derive(Debug, serde::Deserialize)]
struct UpstoxPositionWire {
    #[serde(default)]
    instrument_token: Option<String>,
    #[serde(default, alias = "trading_symbol")]
    tradingsymbol: Option<String>,
    #[serde(default)]
    isin: Option<String>,
    #[serde(default)]
    product: Option<String>,
    #[serde(default)]
    quantity: Option<Value>,
    #[serde(default)]
    net_price: Option<Value>,
    #[serde(default)]
    pnl: Option<Value>,
    #[serde(default)]
    last_price: Option<Value>,
}

fn quantity_field(
    value: &Option<Value>,
    order_id: &str,
    field: &str,
) -> Result<Quantity, BrokerError> {
    value
        .as_ref()
        .and_then(wire::quantity_from_json)
        .ok_or_else(|| BrokerError::Transport(format!("upstox order {order_id} missing {field}")))
}

#[async_trait]
impl BrokerExecutor for UpstoxExecutor {
    fn name(&self) -> &str {
        "upstox"
    }

    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        let started = Instant::now();
        let body = self.get_upstox("/user/profile").await?;
        let latency_ms = latency_millis(started.elapsed());
        let profile: UserProfile = Self::upstox_data(body)?;
        if profile.user_id.is_empty() {
            return Err(BrokerError::Auth("empty upstox user id".into()));
        }
        Ok(BrokerHealth {
            broker: "upstox".into(),
            session_valid: true,
            authenticated_user: Some(profile.user_id),
            latency: Some(latency_ms),
            detail: "upstox session active".into(),
        })
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        let spec = self.spec_for(&req.instrument);
        let validated = ValidatedOrder::validate(req, &spec)?;
        self.place_validated_order(validated).await
    }

    async fn place_validated_order(&self, order: ValidatedOrder) -> Result<OrderAck, BrokerError> {
        let payload = Self::build_validated_order_payload(&order)?;
        let req = order.into_inner();
        let body = self
            .request_upstox_traced(
                Method::POST,
                "/order/place",
                Some(serde_json::to_value(&payload).map_err(|e| {
                    BrokerError::InvalidRequest(format!("order payload serialize: {e}"))
                })?),
                req.trace_context.as_ref(),
                Some(req.client_order_id.as_uuid()),
            )
            .await?;
        let data: OrderIdData = Self::upstox_data(body)?;
        Ok(OrderAck {
            order_id: data.order_id,
            client_order_id: req.client_order_id,
            exchange_order_id: None,
            status: OrderStatus::New,
            timestamp: Utc::now(),
            correlation_id: req.correlation_id,
            client_id: req.client_id.clone(),
            trace_context: req.trace_context,
        })
    }

    /// Upstox modify semantics require the full order definition; the current
    /// order detail is read first, then patched with the new legs.
    async fn modify_order(&self, req: &ModifyRequest) -> Result<OrderAck, BrokerError> {
        req.validate()
            .map_err(|e| BrokerError::InvalidRequest(e.to_string()))?;
        if req.leg.is_some() {
            return Err(BrokerError::InvalidRequest(
                "upstox modify does not support the `leg` field".into(),
            ));
        }
        if let Some(v) = req.variety
            && !matches!(v, OrderVariety::Regular | OrderVariety::Amo)
        {
            return Err(BrokerError::InvalidRequest(format!(
                "upstox modify does not support order variety {v:?}"
            )));
        }
        let new_validity = match req.new_tif {
            None => None,
            Some(TimeInForce::Day) => Some("DAY".to_string()),
            Some(TimeInForce::Ioc) => Some("IOC".to_string()),
            Some(other) => {
                return Err(BrokerError::InvalidRequest(format!(
                    "upstox modify does not support new_tif {other:?}"
                )));
            }
        };
        let (new_type_token, type_price, type_trigger) = match req.new_order_type {
            None => (None, None, None),
            Some(OrderType::Market) => (Some("MARKET"), None, None),
            Some(OrderType::Limit(p)) => (Some("LIMIT"), Some(p), None),
            Some(OrderType::StopLoss(t)) => (Some("SL-M"), None, Some(t)),
            Some(OrderType::StopLimit { trigger, limit }) => {
                (Some("SL"), Some(limit), Some(trigger))
            }
        };
        let new_price = req.new_price.or(type_price);
        let new_trigger = req.new_trigger_price.or(type_trigger);
        let new_quantity = req.new_qty;
        let order_id =
            resolve_venue_order_id(self, req.order_id.as_ref(), req.client_order_id).await?;
        let order_id = order_id.as_str();
        let current: UpstoxOrderWire = {
            let value = self
                .get_upstox(&format!("/order/details/{order_id}"))
                .await?;
            let history: Vec<UpstoxOrderWire> = Self::upstox_data(value)?;
            history
                .last()
                .cloned()
                .ok_or_else(|| BrokerError::OrderNotFound(order_id.to_string()))?
        };
        let payload = UpstoxOrderPayload {
            quantity: quantity_to_u32_exact(match new_quantity {
                Some(q) => q.value(),
                None => quantity_field(&current.quantity, order_id, "quantity")?.value(),
            })?,
            // The modify keeps the order's own product; an order history without one is
            // refused rather than sent as delivery (gap 0020).
            product: current.product.clone().ok_or_else(|| {
                BrokerError::InvalidRequest(format!(
                    "upstox order {order_id} has no product; refusing to modify it"
                ))
            })?,
            // The modify keeps the order's own validity; refuse rather than guess DAY.
            validity: match new_validity {
                Some(v) => v,
                None => current.validity.clone().ok_or_else(|| {
                    BrokerError::InvalidRequest(format!(
                        "upstox order {order_id} has no validity; refusing to modify it"
                    ))
                })?,
            },
            price: Some(match new_price {
                Some(p) => format_fixed_exact(p.value(), 2)?,
                None => current
                    .price
                    .as_ref()
                    .and_then(wire::decimal_from_json)
                    .map(|d| format_fixed_exact(d, 2))
                    .transpose()?
                    .unwrap_or_else(|| "0.00".to_string()),
            }),
            tag: None,
            instrument_token: current.instrument_token.clone().unwrap_or_default(),
            order_type: match new_type_token {
                Some(t) => t.to_string(),
                None => current
                    .order_type
                    .clone()
                    .unwrap_or_else(|| "MARKET".to_string()),
            },
            transaction_type: match side_of(&current) {
                OrderSide::Sell => "SELL".to_string(),
                OrderSide::Buy => "BUY".to_string(),
            },
            disclosed_quantity: match req.new_disclosed_qty {
                Some(d) => quantity_to_u32_exact(d.value())?,
                None => 0,
            },
            // Carry the existing order's trigger (a zero wire trigger means none).
            trigger_price: match new_trigger {
                Some(t) => Some(format_fixed_exact(t.value(), 2)?),
                None => current
                    .trigger_price
                    .as_ref()
                    .and_then(wire::decimal_from_json)
                    .filter(|d| !d.is_zero())
                    .map(|d| format_fixed_exact(d, 2))
                    .transpose()?,
            },
            is_amo: false,
            order_id: Some(order_id.to_string()),
        };

        let body = self
            .request_upstox(
                Method::PUT,
                "/order/modify",
                Some(serde_json::to_value(&payload).map_err(|e| {
                    BrokerError::InvalidRequest(format!("modify payload serialize: {e}"))
                })?),
            )
            .await?;
        let data: OrderIdData = Self::upstox_data(body)?;
        Ok(OrderAck::new(
            data.order_id,
            req.client_order_id
                .map(|c| c.as_uuid())
                .unwrap_or_else(uuid::Uuid::nil),
            OrderStatus::New,
            Utc::now(),
        ))
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<(), BrokerError> {
        req.validate()
            .map_err(|e| BrokerError::InvalidRequest(e.to_string()))?;
        if req.leg.is_some() {
            return Err(BrokerError::InvalidRequest(
                "upstox cancel does not support the `leg` field".into(),
            ));
        }
        let order_id =
            resolve_venue_order_id(self, req.order_id.as_ref(), req.client_order_id).await?;
        let path = format!("/order/cancel?order_id={order_id}");
        let _ = self.request_upstox(Method::DELETE, &path, None).await?;
        Ok(())
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        let value = self.get_upstox("/order/book").await?;
        let orders: Vec<UpstoxOrderWire> = Self::upstox_data(value)?;
        orders
            .into_iter()
            .map(|o| {
                let instrument = instrument_of(
                    o.exchange.as_deref(),
                    o.instrument_token.as_deref(),
                    o.tradingsymbol.as_deref(),
                    o.instrument_isin.as_deref(),
                )?;
                let client_order_id = o
                    .tag
                    .as_deref()
                    .and_then(DecodedOrderTag::decode)
                    .and_then(|decoded| decoded.exact_uuid());
                Ok(OrderSnapshot {
                    average_price: o
                        .average_price
                        .as_ref()
                        .and_then(wire::price_from_json)
                        .filter(|p| !p.value().is_zero()),
                    order_id: o.order_id.clone(),
                    client_order_id,
                    exchange_order_id: o.exchange_order_id.clone(),
                    tag: o.tag.clone(),
                    instrument,
                    side: side_of(&o),
                    order_type: order_type_of(&o)?,
                    quantity: quantity_field(&o.quantity, &o.order_id, "quantity")?,
                    filled_quantity: quantity_field(
                        &o.filled_quantity,
                        &o.order_id,
                        "filled_quantity",
                    )?,
                    price: o.price.as_ref().and_then(wire::price_from_json),
                    trigger_price: o.trigger_price.as_ref().and_then(wire::price_from_json),
                    status: status_of(&o),
                    product: o.product.as_deref().and_then(Product::from_upstox),
                    timestamp: o
                        .exchange_timestamp
                        .as_deref()
                        .and_then(wire::parse_broker_ist_datetime)
                        .unwrap_or_else(Utc::now),
                })
            })
            .collect()
    }

    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        let value = self.get_upstox("/portfolio/short-term-positions").await?;
        let positions: Vec<UpstoxPositionWire> = Self::upstox_data(value)?;
        positions
            .into_iter()
            .map(|p| {
                let instrument = instrument_of(
                    None,
                    p.instrument_token.as_deref(),
                    p.tradingsymbol.as_deref(),
                    p.isin.as_deref(),
                )?;
                let sym = p.tradingsymbol.as_deref().unwrap_or("?");
                let qty = p
                    .quantity
                    .as_ref()
                    .and_then(wire::decimal_from_json)
                    .ok_or_else(|| {
                        BrokerError::Transport(format!("upstox position {sym} missing quantity"))
                    })?;
                let quantity = Quantity::try_new(qty.abs()).map_err(|e| {
                    BrokerError::Transport(format!("upstox position {sym} invalid quantity: {e}"))
                })?;
                let average_price = p
                    .net_price
                    .as_ref()
                    .and_then(wire::price_from_json)
                    .ok_or_else(|| {
                        BrokerError::Transport(format!("upstox position {sym} missing net_price"))
                    })?;
                let side = if qty.is_zero() {
                    PositionSide::Flat
                } else if qty.is_sign_negative() {
                    PositionSide::Short
                } else {
                    PositionSide::Long
                };
                Ok(BrokerPosition {
                    instrument,
                    product: p
                        .product
                        .as_deref()
                        .and_then(Product::from_upstox)
                        .unwrap_or(Product::Delivery),
                    side,
                    quantity,
                    average_price,
                    realized_pnl: p
                        .pnl
                        .as_ref()
                        .and_then(wire::decimal_from_json)
                        .map(Money::inr),
                    last_price: p.last_price.as_ref().and_then(wire::price_from_json),
                })
            })
            .collect()
    }

    async fn fetch_margins(&self) -> Result<BrokerMargins, BrokerError> {
        let value = self.get_upstox("/user/funds-and-margin").await?;
        let data = value.get("data").cloned().unwrap_or(Value::Null);

        let available_cash = data
            .get("available_margin")
            .and_then(wire::decimal_from_json)
            .or_else(|| {
                data.get("equity")
                    .and_then(|eq| eq.get("available_margin"))
                    .and_then(wire::decimal_from_json)
            })
            .or_else(|| {
                let equity = data.get("equity_cash").and_then(wire::decimal_from_json);
                let commodity = data.get("commodity_cash").and_then(wire::decimal_from_json);
                match (equity, commodity) {
                    (Some(e), Some(c)) => Some(e + c),
                    (Some(e), None) => Some(e),
                    (None, Some(c)) => Some(c),
                    (None, None) => None,
                }
            })
            .unwrap_or(Decimal::ZERO);
        let used = data
            .get("used_margin")
            .and_then(wire::decimal_from_json)
            .or_else(|| {
                data.get("equity")
                    .and_then(|eq| eq.get("used_margin"))
                    .and_then(wire::decimal_from_json)
            })
            .unwrap_or_else(|| {
                data.get("equity_margin_utilised")
                    .and_then(|seg| seg.get("debits"))
                    .and_then(wire::decimal_from_json)
                    .unwrap_or(Decimal::ZERO)
                    + data
                        .get("commodity_margin_utilised")
                        .and_then(|seg| seg.get("debits"))
                        .and_then(wire::decimal_from_json)
                        .unwrap_or(Decimal::ZERO)
            });
        let collateral = data
            .get("collateral")
            .and_then(wire::decimal_from_json)
            .unwrap_or(Decimal::ZERO);
        Ok(BrokerMargins {
            available_cash: Money::inr(available_cash),
            used_margin: Money::inr(used),
            collateral: Money::inr(collateral),
        })
    }

    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError> {
        let value = self
            .get_upstox(&format!("/order/details/{order_id}"))
            .await?;
        let history: Vec<OrderHistoryEntry> = Self::upstox_data(value)?;
        if let Some(last) = history.last() {
            return Ok(mapping::order_status(&last.status));
        }
        Err(BrokerError::OrderNotFound(order_id.to_string()))
    }
}

fn latency_millis(d: Duration) -> Decimal {
    Decimal::new(d.as_millis() as i64, 0)
}
