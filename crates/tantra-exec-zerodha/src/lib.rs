//! Zerodha (Kite Connect v3) execution adapter.
//!
//! M2 full surface:
//! - REST: place/modify/cancel, order book, positions, margins — with exact
//!   [`rust_decimal::Decimal`] decoding of broker JSON (exchange floats never
//!   reach the domain layer; serde_json's shortest round-trip text keeps
//!   rupee/paise values exact).
//! - Postback checksum/decoding (always built); the bounded Tokio HTTP webhook listener
//!   `PostbackListener` requires the `postback-listener` feature.
//! - Kite Ticker order-update stream: [`ticker`].
//!
//! Kite Connect v3 rate limits (3 order calls/s, 10 general calls/s) are
//! enforced by wrapping with [`tantra_exec_core::RateLimitedBroker`] via
//! [`ZerodhaExecutor::rate_limited`].

pub mod mapping;
mod postback;
#[cfg(feature = "postback-listener")]
mod postback_listener;
mod ticker;

pub use postback::{
    KitePostback, PostbackConfig, decode_postback_payload, decode_postback_payload_with_fees,
    postback_checksum, verify_postback_checksum,
};
#[cfg(feature = "postback-listener")]
pub use postback_listener::PostbackListener;
pub use ticker::{
    KiteTickerOrderStream, KiteTickerOrderUpdate, TICKER_WS_URL, TickerConnectConfig,
    TickerSupervisorState, WS_FRAME_CHANNEL_CAPACITY, parse_order_update_frame,
    redact_ws_query_secrets, spawn_order_updates, spawn_order_updates_with,
    spawn_order_updates_with_provider, spawn_supervised_order_updates,
};

use async_trait::async_trait;
use chrono::Utc;
use reqwest::Method;
use reqwest::header::{HeaderMap, HeaderValue};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

use tantra_core::{
    CancelRequest, InstrumentId, ModifyRequest, Money, OrderAck, OrderRequest, OrderSide,
    OrderStatus, OrderType, Quantity, TimeInForce,
};
use tantra_exec_auth::{StaticTokenProvider, TokenProvider};
use tantra_exec_core::BasketMarginEstimate;
use tantra_exec_core::decimal::{format_fixed_exact, quantity_to_u32_exact};
use tantra_exec_core::wire;
use tantra_exec_core::{
    BrokerError, BrokerExecutor, BrokerHealth, BrokerMargins, BrokerPosition, BrokerTrade,
    DecodedOrderTag, IcebergOrderExecutor, InstrumentSpec, OrderSnapshot, PositionSide, Product,
    ProductCodes, RateLimitedBroker, ValidatedOrder, resolve_venue_order_id,
};

/// Zerodha Kite Connect execution adapter.
pub struct ZerodhaExecutor {
    /// Zerodha API key
    pub api_key: String,
    /// Initial user session access token (fallback/compatibility field)
    pub access_token: tantra_core::SecretString,
    /// Base URL (configurable for testing)
    pub base_url: String,
    /// Explicit TTL in minutes required when submitting `TimeInForce::Gtc` as Kite `TTL`
    pub validity_ttl_minutes: Option<u32>,
    token_provider: Arc<dyn TokenProvider>,
    instrument_specs: HashMap<InstrumentId, InstrumentSpec>,
    client: reqwest::Client,
}

impl std::fmt::Debug for ZerodhaExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ZerodhaExecutor")
            .field("api_key", &self.api_key)
            .field("access_token", &"[REDACTED]")
            .field("base_url", &self.base_url)
            .field("validity_ttl_minutes", &self.validity_ttl_minutes)
            .finish()
    }
}

impl ZerodhaExecutor {
    /// Default Kite Connect API endpoint.
    pub const DEFAULT_BASE_URL: &'static str = "https://api.kite.trade";

    /// Request timeout applied to every REST call.
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

    /// Create a new Zerodha execution adapter (default product: CNC delivery).
    pub fn new(api_key: impl Into<String>, access_token: impl Into<String>) -> Self {
        Self::with_base_url(api_key, access_token, Self::DEFAULT_BASE_URL)
    }

    /// Create adapter with custom base URL (useful for integration testing and local mocks).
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
            validity_ttl_minutes: None,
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
            validity_ttl_minutes: None,
            token_provider,
            instrument_specs: HashMap::new(),
            client: tantra_exec_auth::egress::build_http_client(
                &tantra_core::EgressConfig::default(),
                Self::REQUEST_TIMEOUT,
            )
            .expect("reqwest client builds without a TLS backend failure"),
        }
    }

    /// Configure explicit Kite `TTL` validity duration in minutes so `TimeInForce::Gtc`
    /// is mapped to `validity=TTL` with `validity_ttl=<minutes>`.
    pub fn with_validity_ttl_minutes(mut self, minutes: u32) -> Result<Self, BrokerError> {
        if minutes == 0 {
            return Err(BrokerError::InvalidRequest(
                "zerodha validity_ttl_minutes must be positive".into(),
            ));
        }
        self.validity_ttl_minutes = Some(minutes);
        Ok(self)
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

    /// Wrap with the Kite Connect rate-limit preset (order bucket 3/s burst 3,
    /// modify 3/s, read/general bucket 10/s per official Kite Connect limits).
    pub fn rate_limited(self) -> Result<RateLimitedBroker<Self>, BrokerError> {
        RateLimitedBroker::preset(self)
    }

    fn auth_headers_with_token(&self, access_token: &str) -> Result<HeaderMap, BrokerError> {
        let mut headers = HeaderMap::new();
        headers.insert("X-Kite-Version", HeaderValue::from_static("3"));
        let auth_str = format!("token {}:{}", self.api_key, access_token);
        let auth_val = HeaderValue::from_str(&auth_str)
            .map_err(|e| BrokerError::Auth(format!("invalid auth header: {e}")))?;
        headers.insert(reqwest::header::AUTHORIZATION, auth_val);
        Ok(headers)
    }

    /// Convert canonical [`OrderRequest`] into a Zerodha form payload using
    /// the default [`InstrumentSpec`] for the exchange.
    pub fn build_order_payload(
        req: &OrderRequest,
    ) -> Result<HashMap<&'static str, String>, BrokerError> {
        let spec = InstrumentSpec::default_for(&req.instrument);
        Self::build_order_payload_with_spec(req, &spec, None)
    }

    /// Convert canonical [`OrderRequest`] into a validated Zerodha form payload.
    pub fn build_order_payload_with_spec(
        req: &OrderRequest,
        spec: &InstrumentSpec,
        validity_ttl_minutes: Option<u32>,
    ) -> Result<HashMap<&'static str, String>, BrokerError> {
        let validated = ValidatedOrder::validate(req.clone(), spec)?;
        Self::build_validated_order_payload(&validated, validity_ttl_minutes)
    }

    /// Look up the Kite `variety` of an open order from the order book.
    ///
    /// Kite routes modify/cancel by `/orders/{variety}/{order_id}`; the
    /// executor trait carries only the order id, so the variety is read from
    /// `GET /orders` (`OrderNotFound` when the order is not in the book).
    async fn lookup_order_variety(&self, order_id: &str) -> Result<&'static str, BrokerError> {
        let value = self.get_kite("/orders").await?;
        let orders: Vec<KiteOrder> = Self::kite_data(value)?;
        let order = orders
            .iter()
            .find(|o| o.order_id == order_id)
            .ok_or_else(|| BrokerError::OrderNotFound(order_id.to_string()))?;
        mapping::kite_variety_token(order.variety.as_deref().unwrap_or("regular"))
    }

    /// Convert MCX unit quantities into Kite contract (lot) counts.
    ///
    /// Kite MCX quantities are lots. The lot size must come from an explicit
    /// [`InstrumentSpec`] registered with [`Self::with_instrument_spec`]; no
    /// lot size is ever guessed (gap 0022).
    fn apply_mcx_contracts(
        &self,
        instrument: InstrumentId,
        form: &mut HashMap<&'static str, String>,
    ) -> Result<(), BrokerError> {
        if instrument.exchange() != tantra_core::Exchange::Mcx {
            return Ok(());
        }
        // gap 0022: no instrument master in this adapter; require a registered spec.
        let spec = self.instrument_specs.get(&instrument).ok_or_else(|| {
            BrokerError::InvalidRequest(format!(
                "zerodha MCX order for {} requires a registered InstrumentSpec lot size",
                instrument.symbol()
            ))
        })?;
        let units: u32 = form
            .get("quantity")
            .and_then(|q| q.parse().ok())
            .ok_or_else(|| BrokerError::InvalidRequest("zerodha order missing quantity".into()))?;
        let lot = spec.lot_size;
        if lot == 0 || !units.is_multiple_of(lot) {
            return Err(BrokerError::InvalidRequest(format!(
                "zerodha MCX quantity {units} is not a multiple of lot size {lot}"
            )));
        }
        form.insert("quantity", (units / lot).to_string());
        Ok(())
    }

    fn build_validated_order_payload(
        validated: &ValidatedOrder,
        validity_ttl_minutes: Option<u32>,
    ) -> Result<HashMap<&'static str, String>, BrokerError> {
        let req = validated.as_request();
        let quantity = validated.quantity_u32();

        let mut form = HashMap::new();
        form.insert("tradingsymbol", req.instrument.symbol().to_string());
        form.insert("exchange", req.instrument.exchange().to_string());

        let trans_type = match req.side {
            OrderSide::Buy => "BUY",
            OrderSide::Sell => "SELL",
        };
        form.insert("transaction_type", trans_type.to_string());

        let (order_type_str, price, trigger) = match req.order_type {
            OrderType::Market => ("MARKET", None, None),
            OrderType::Limit(p) => ("LIMIT", Some(format_fixed_exact(p.value(), 2)?), None),
            OrderType::StopLoss(p) => ("SL-M", None, Some(format_fixed_exact(p.value(), 2)?)),
            OrderType::StopLimit { trigger, limit } => (
                "SL",
                Some(format_fixed_exact(limit.value(), 2)?),
                Some(format_fixed_exact(trigger.value(), 2)?),
            ),
        };
        form.insert("order_type", order_type_str.to_string());
        if let Some(p) = price {
            form.insert("price", p);
        }
        if let Some(t) = trigger {
            form.insert("trigger_price", t);
        }

        form.insert("quantity", quantity.to_string());
        form.insert("product", req.product.require_token("zerodha")?.to_string());

        match req.tif {
            TimeInForce::Day => {
                form.insert("validity", "DAY".to_string());
            }
            TimeInForce::Ioc => {
                form.insert("validity", "IOC".to_string());
            }
            TimeInForce::Gtc => {
                let ttl = validity_ttl_minutes.filter(|&m| m > 0).ok_or_else(|| {
                    BrokerError::InvalidRequest(
                        "TimeInForce::Gtc on Zerodha requires explicit validity_ttl_minutes > 0"
                            .into(),
                    )
                })?;
                form.insert("validity", "TTL".to_string());
                form.insert("validity_ttl", ttl.to_string());
            }
            TimeInForce::Ttl { minutes } => {
                form.insert("validity", "TTL".to_string());
                form.insert("validity_ttl", minutes.to_string());
            }
        }
        form.insert("tag", validated.wire_tag_for_broker("zerodha"));

        Ok(form)
    }

    /// Build the Kite order-modify form from a [`ModifyRequest`]: price,
    /// trigger price, quantity, order type, disclosed quantity and validity
    /// (incl. TTL). The `leg` field has no Kite modify route and is refused.
    pub fn build_modify_payload(
        req: &ModifyRequest,
        validity_ttl_minutes: Option<u32>,
    ) -> Result<HashMap<&'static str, String>, BrokerError> {
        req.validate()
            .map_err(|e| BrokerError::InvalidRequest(e.to_string()))?;
        if req.leg.is_some() {
            return Err(BrokerError::InvalidRequest(
                "zerodha modify does not support the `leg` field".into(),
            ));
        }
        let mut form: HashMap<&'static str, String> = HashMap::new();
        if let Some(ot) = req.new_order_type {
            let (token, price, trigger) = match ot {
                OrderType::Market => ("MARKET", None, None),
                OrderType::Limit(p) => ("LIMIT", Some(p), None),
                OrderType::StopLoss(t) => ("SL-M", None, Some(t)),
                OrderType::StopLimit { trigger, limit } => ("SL", Some(limit), Some(trigger)),
            };
            form.insert("order_type", token.to_string());
            if let Some(p) = price {
                form.insert("price", format_fixed_exact(p.value(), 2)?);
            }
            if let Some(t) = trigger {
                form.insert("trigger_price", format_fixed_exact(t.value(), 2)?);
            }
        }
        if let Some(p) = req.new_price {
            form.insert("price", format_fixed_exact(p.value(), 2)?);
        }
        if let Some(t) = req.new_trigger_price {
            form.insert("trigger_price", format_fixed_exact(t.value(), 2)?);
        }
        if let Some(q) = req.new_qty {
            form.insert("quantity", quantity_to_u32_exact(q.value())?.to_string());
        }
        if let Some(d) = req.new_disclosed_qty {
            form.insert(
                "disclosed_quantity",
                quantity_to_u32_exact(d.value())?.to_string(),
            );
        }
        if let Some(tif) = req.new_tif {
            match tif {
                TimeInForce::Day => {
                    form.insert("validity", "DAY".to_string());
                }
                TimeInForce::Ioc => {
                    form.insert("validity", "IOC".to_string());
                }
                TimeInForce::Gtc => {
                    let ttl = validity_ttl_minutes.filter(|&m| m > 0).ok_or_else(|| {
                        BrokerError::InvalidRequest(
                            "new_tif Gtc on Zerodha requires explicit validity_ttl_minutes > 0"
                                .into(),
                        )
                    })?;
                    form.insert("validity", "TTL".to_string());
                    form.insert("validity_ttl", ttl.to_string());
                }
                TimeInForce::Ttl { minutes } => {
                    form.insert("validity", "TTL".to_string());
                    form.insert("validity_ttl", minutes.to_string());
                }
            }
        }
        Ok(form)
    }

    /// Build the Kite `/margins/basket` JSON body: one object per order with
    /// exact decimal prices (never routed through floating point).
    pub fn build_basket_margin_body(orders: &[OrderRequest]) -> Result<String, BrokerError> {
        if orders.is_empty() {
            return Err(BrokerError::InvalidRequest(
                "basket margin needs at least one order".into(),
            ));
        }
        fn js(s: &str) -> Result<String, BrokerError> {
            serde_json::to_string(s).map_err(|e| BrokerError::InvalidRequest(e.to_string()))
        }
        let mut parts = Vec::with_capacity(orders.len());
        for o in orders {
            let f = Self::build_order_payload(o)?;
            let get = |k: &str| f.get(k).cloned().unwrap_or_default();
            let num = |k: &str| f.get(k).cloned().unwrap_or_else(|| "0".to_string());
            parts.push(format!(
                "{{\"exchange\":{},\"tradingsymbol\":{},\"transaction_type\":{},\"variety\":\"regular\",\"product\":{},\"order_type\":{},\"quantity\":{},\"price\":{},\"trigger_price\":{}}}",
                js(&get("exchange"))?,
                js(&get("tradingsymbol"))?,
                js(&get("transaction_type"))?,
                js(&get("product"))?,
                js(&get("order_type"))?,
                num("quantity"),
                num("price"),
                num("trigger_price"),
            ));
        }
        Ok(format!("[{}]", parts.join(",")))
    }

    async fn request_kite(
        &self,
        method: Method,
        path: &str,
        body: KiteBody,
    ) -> Result<Value, BrokerError> {
        self.request_kite_traced(method, path, body, None, None)
            .await
    }

    /// Instrumented HTTP dispatch with single-flight auth refresh + one retry
    /// on `BrokerError::Auth`.
    async fn request_kite_traced(
        &self,
        method: Method,
        path: &str,
        body: KiteBody,
        trace_context: Option<&tantra_core::TraceContext>,
        ambiguous_on_io_err: Option<Uuid>,
    ) -> Result<Value, BrokerError> {
        let tokens = self
            .token_provider
            .current()
            .await
            .map_err(|e| BrokerError::Auth(format!("kite token provider failed: {e}")))?;
        let first_token = tokens.access_token.expose_secret().to_string();

        match self
            .send_kite_once(
                method.clone(),
                path,
                body.clone(),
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
                        self.send_kite_once(
                            method,
                            path,
                            body,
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

    async fn send_kite_once(
        &self,
        method: Method,
        path: &str,
        body: KiteBody,
        trace_context: Option<&tantra_core::TraceContext>,
        ambiguous_on_io_err: Option<Uuid>,
        access_token: &str,
    ) -> Result<Value, BrokerError> {
        let span = tracing::info_span!(
            "broker_http_request",
            broker = "zerodha",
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
        let req = match body {
            KiteBody::Form(form) => req.form(&form),
            KiteBody::Json(text) => req
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(text),
            KiteBody::Empty => req,
        };
        let started = Instant::now();
        let res = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                let duration = started.elapsed();
                tantra_exec_core::telemetry::record_http_request("zerodha", path, 0, duration);
                return Err(classify_send_error(e, ambiguous_on_io_err));
            }
        };
        let status = res.status().as_u16();
        let duration = started.elapsed();
        span.record("http.status_code", status);
        tantra_exec_core::telemetry::record_http_request("zerodha", path, status, duration);

        let text = res.text().await.map_err(|e| match ambiguous_on_io_err {
            Some(client_order_id) => BrokerError::OutcomeUnknown {
                client_order_id,
                message: format!("failed to read kite reply: {e}"),
            },
            None => BrokerError::Transport(format!("failed to read kite reply: {e}")),
        })?;
        let value: Value = serde_json::from_str(&text)
            .map_err(|_| BrokerError::Transport(format!("non-JSON kite reply (HTTP {status})")))?;
        if status >= 400 || value.get("status").and_then(Value::as_str) == Some("error") {
            let message = value
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown kite error")
                .to_string();
            let error_type = value
                .get("error_type")
                .and_then(Value::as_str)
                .unwrap_or_default();
            return Err(map_kite_error(status, &message, error_type));
        }
        Ok(value)
    }

    /// Extract Kite's `data` member and deserialize into the canonical shape.
    fn kite_data<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, BrokerError> {
        let data = value.get("data").cloned().unwrap_or(Value::Null);
        serde_json::from_value(data)
            .map_err(|e| BrokerError::Transport(format!("unparseable kite data: {e}")))
    }

    async fn get_kite(&self, path: &str) -> Result<Value, BrokerError> {
        self.request_kite(Method::GET, path, KiteBody::Empty).await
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

/// Map Kite Connect errors into the canonical [`BrokerError`] taxonomy.
pub fn map_kite_error(status: u16, message: &str, error_type: &str) -> BrokerError {
    if status == 429
        || error_type.eq_ignore_ascii_case("TooManyRequests")
        || error_type.eq_ignore_ascii_case("RateLimitException")
    {
        return BrokerError::RateLimited(message.to_string());
    }
    if status == 401 || status == 403 {
        return BrokerError::Auth(message.to_string());
    }
    match error_type {
        "TokenException" | "TwoFactorAuthException" => BrokerError::Auth(message.to_string()),
        "InputException" | "DataException" | "ParseException" => {
            BrokerError::InvalidRequest(message.to_string())
        }
        "NetworkException" | "GatewayException" => BrokerError::Transport(message.to_string()),
        _ => BrokerError::Rejected(message.to_string()),
    }
}

#[derive(Debug, serde::Deserialize)]
struct UserProfile {
    user_id: String,
}

fn kite_product_or_default(token: &str) -> Product {
    Product::from_zerodha(token).unwrap_or(Product::Delivery)
}

fn latency_millis(d: Duration) -> Decimal {
    Decimal::new(d.as_millis() as i64, 0)
}

#[async_trait]
impl BrokerExecutor for ZerodhaExecutor {
    fn name(&self) -> &str {
        "zerodha"
    }

    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        let started = Instant::now();
        let body = self.get_kite("/user/profile").await?;
        let latency_ms = latency_millis(started.elapsed());
        let profile: UserProfile = Self::kite_data(body)?;
        Ok(BrokerHealth {
            broker: "zerodha".into(),
            session_valid: true,
            authenticated_user: Some(profile.user_id),
            latency: Some(latency_ms),
            detail: "kite session active".into(),
        })
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        let spec = self.spec_for(&req.instrument);
        let validated = ValidatedOrder::validate(req, &spec)?;
        self.place_validated_order(validated).await
    }

    async fn place_validated_order(&self, order: ValidatedOrder) -> Result<OrderAck, BrokerError> {
        let mut form = Self::build_validated_order_payload(&order, self.validity_ttl_minutes)?;
        let variety = mapping::kite_variety(order.variety)?;
        self.apply_mcx_contracts(order.instrument.clone(), &mut form)?;
        let req = order.into_inner();
        let path = format!("/orders/{variety}");
        let value = self
            .request_kite_traced(
                Method::POST,
                &path,
                KiteBody::Form(form),
                req.trace_context.as_ref(),
                Some(req.client_order_id.as_uuid()),
            )
            .await?;
        let data: PlaceOrderData = Self::kite_data(value)?;
        Ok(OrderAck {
            order_id: data.order_id,
            client_order_id: req.client_order_id,
            exchange_order_id: None,
            status: OrderStatus::New,
            timestamp: Utc::now(),
            correlation_id: req.correlation_id,
            client_id: req.client_id,
            trace_context: req.trace_context,
        })
    }

    async fn modify_order(&self, req: &ModifyRequest) -> Result<OrderAck, BrokerError> {
        let mut form = Self::build_modify_payload(req, self.validity_ttl_minutes)?;
        if req.new_qty.is_some() {
            self.apply_mcx_contracts(req.instrument.clone(), &mut form)?;
        }
        let order_id =
            resolve_venue_order_id(self, req.order_id.as_ref(), req.client_order_id).await?;
        let variety = match req.variety {
            Some(v) => mapping::kite_variety(v)?,
            None => self.lookup_order_variety(&order_id).await?,
        };
        let value = self
            .request_kite(
                Method::PUT,
                &format!("/orders/{variety}/{order_id}"),
                KiteBody::Form(form),
            )
            .await?;
        let data: PlaceOrderData = Self::kite_data(value)?;
        let client = req
            .client_order_id
            .map(|c| c.as_uuid())
            .unwrap_or_else(uuid::Uuid::nil);
        Ok(OrderAck::new(
            data.order_id,
            client,
            OrderStatus::New,
            Utc::now(),
        ))
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<(), BrokerError> {
        req.validate()
            .map_err(|e| BrokerError::InvalidRequest(e.to_string()))?;
        if req.leg.is_some() {
            return Err(BrokerError::InvalidRequest(
                "zerodha cancel does not support the `leg` field".into(),
            ));
        }
        let order_id =
            resolve_venue_order_id(self, req.order_id.as_ref(), req.client_order_id).await?;
        let variety = match req.variety {
            Some(v) => mapping::kite_variety(v)?,
            None => self.lookup_order_variety(&order_id).await?,
        };
        let path = format!("/orders/{variety}/{order_id}");
        let _ = self
            .request_kite(Method::DELETE, &path, KiteBody::Empty)
            .await?;
        Ok(())
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        let value = self.get_kite("/orders").await?;
        let orders: Vec<KiteOrder> = Self::kite_data(value)?;
        orders
            .into_iter()
            .map(|o| {
                let instrument = InstrumentId::try_new(
                    mapping::try_exchange(&o.exchange)?,
                    o.tradingsymbol.clone(),
                )
                .map_err(|e| BrokerError::Transport(format!("invalid zerodha instrument: {e}")))?;
                let quantity = o
                    .quantity
                    .and_then(|v| wire::quantity_from_json(&v))
                    .ok_or_else(|| {
                        BrokerError::Transport(format!(
                            "zerodha order {} missing quantity",
                            o.order_id
                        ))
                    })?;
                let filled = o
                    .filled_quantity
                    .and_then(|v| wire::quantity_from_json(&v))
                    .ok_or_else(|| {
                        BrokerError::Transport(format!(
                            "zerodha order {} missing filled_quantity",
                            o.order_id
                        ))
                    })?;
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
                    order_id: o.order_id,
                    client_order_id,
                    exchange_order_id: o.exchange_order_id,
                    tag: o.tag,
                    instrument,
                    side: mapping::order_side(&o.transaction_type),
                    order_type: mapping::order_type(
                        &o.order_type,
                        o.price.clone(),
                        o.trigger_price.clone(),
                    )?,
                    quantity,
                    filled_quantity: filled,
                    price: o.price.and_then(|v| wire::price_from_json(&v)),
                    trigger_price: o.trigger_price.and_then(|v| wire::price_from_json(&v)),
                    status: mapping::order_status(&o.status),
                    product: Product::from_zerodha(&o.product),
                    timestamp: o
                        .order_timestamp
                        .as_deref()
                        .and_then(wire::parse_broker_ist_datetime)
                        .unwrap_or_else(Utc::now),
                })
            })
            .collect()
    }

    async fn fetch_trades(&self, order_id: &str) -> Result<Vec<BrokerTrade>, BrokerError> {
        let value = self.get_kite(&format!("/orders/{order_id}/trades")).await?;
        let rows: Vec<KiteTrade> = Self::kite_data(value)?;
        rows.into_iter()
            .map(|t| {
                let bad = |what: &str| {
                    BrokerError::Transport(format!(
                        "zerodha trade {} of order {order_id}: {what}",
                        t.trade_id
                    ))
                };
                let price = t
                    .average_price
                    .as_ref()
                    .and_then(wire::price_from_json)
                    .filter(|p| !p.value().is_zero())
                    .ok_or_else(|| bad("missing or zero price"))?;
                let quantity = t
                    .quantity
                    .as_ref()
                    .and_then(wire::quantity_from_json)
                    .ok_or_else(|| bad("missing or invalid quantity"))?;
                let timestamp = t
                    .fill_timestamp
                    .as_deref()
                    .or(t.exchange_timestamp.as_deref())
                    .and_then(wire::parse_broker_ist_datetime)
                    .ok_or_else(|| bad("missing or invalid fill time"))?;
                let (fee, fee_breakdown) = t.fees.resolve();
                Ok(BrokerTrade {
                    trade_id: t.trade_id.clone(),
                    order_id: t.order_id.clone().unwrap_or_else(|| order_id.to_string()),
                    price,
                    quantity,
                    timestamp,
                    fee,
                    fee_breakdown,
                })
            })
            .collect()
    }

    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        let value = self.get_kite("/portfolio/positions").await?;
        let data: KitePositions = Self::kite_data(value)?;
        data.net
            .into_iter()
            .map(|p| {
                let instrument = InstrumentId::try_new(
                    mapping::try_exchange(&p.exchange)?,
                    p.tradingsymbol.clone(),
                )
                .map_err(|e| BrokerError::Transport(format!("invalid zerodha instrument: {e}")))?;
                let sym = &p.tradingsymbol;
                let qty = p
                    .quantity
                    .and_then(|v| wire::decimal_from_json(&v))
                    .ok_or_else(|| {
                        BrokerError::Transport(format!("zerodha position {sym} missing quantity"))
                    })?;
                let quantity = Quantity::try_new(qty.abs()).map_err(|e| {
                    BrokerError::Transport(format!("zerodha position {sym} invalid quantity: {e}"))
                })?;
                let average_price = p
                    .average_price
                    .and_then(|v| wire::price_from_json(&v))
                    .ok_or_else(|| {
                        BrokerError::Transport(format!(
                            "zerodha position {sym} missing average_price"
                        ))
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
                    product: kite_product_or_default(&p.product),
                    side,
                    quantity,
                    average_price,
                    realized_pnl: p
                        .pnl
                        .and_then(|v| wire::decimal_from_json(&v))
                        .map(Money::inr),
                    last_price: p.last_price.and_then(|v| wire::price_from_json(&v)),
                })
            })
            .collect()
    }

    async fn fetch_margins(&self) -> Result<BrokerMargins, BrokerError> {
        let value = self.get_kite("/user/margins").await?;
        let segments: HashMap<String, KiteMarginSegment> = Self::kite_data(value)?;
        let equity = segments
            .get("equity")
            .ok_or_else(|| BrokerError::Transport("kite margins missing equity segment".into()))?;
        let available_cash = equity
            .available
            .get("cash")
            .and_then(wire::decimal_from_json)
            .or_else(|| {
                equity
                    .available
                    .get("live_balance")
                    .and_then(wire::decimal_from_json)
            })
            .unwrap_or(Decimal::ZERO);
        // Commodity (MCX) segment margins are part of the account total.
        let commodity = segments.get("commodity");
        let used_margin = equity
            .utilised
            .values()
            .chain(commodity.iter().flat_map(|c| c.utilised.values()))
            .filter_map(wire::decimal_from_json)
            .sum::<Decimal>();
        let commodity_cash = commodity
            .and_then(|c| {
                c.available
                    .get("cash")
                    .or_else(|| c.available.get("live_balance"))
            })
            .and_then(wire::decimal_from_json)
            .unwrap_or(Decimal::ZERO);
        let available_cash = available_cash + commodity_cash;
        let collateral_of = |seg: &KiteMarginSegment| {
            seg.available
                .get("collateral")
                .and_then(wire::decimal_from_json)
                .unwrap_or(Decimal::ZERO)
        };
        let collateral = collateral_of(equity) + commodity.map(collateral_of).unwrap_or_default();
        Ok(BrokerMargins {
            available_cash: Money::inr(available_cash),
            used_margin: Money::inr(used_margin),
            collateral: Money::inr(collateral),
        })
    }

    async fn estimate_basket_margin(
        &self,
        orders: &[OrderRequest],
    ) -> Result<BasketMarginEstimate, BrokerError> {
        let body = Self::build_basket_margin_body(orders)?;
        let value = self
            .request_kite(
                Method::POST,
                "/margins/basket?consider_positions=true&mode=compact",
                KiteBody::Json(body),
            )
            .await?;
        let data = value.get("data").unwrap_or(&Value::Null);
        let total = |v: Option<&Value>, what: &str| -> Result<Money, BrokerError> {
            v.and_then(|x| x.get("total"))
                .and_then(wire::decimal_from_json)
                .map(Money::inr)
                .ok_or_else(|| BrokerError::Transport(format!("kite basket margin missing {what}")))
        };
        let initial = total(data.get("initial"), "initial.total")?;
        let final_ = total(data.get("final"), "final.total")?;
        let legs = data
            .get("orders")
            .and_then(Value::as_array)
            .ok_or_else(|| BrokerError::Transport("kite basket margin missing orders".into()))?;
        if legs.len() != orders.len() {
            return Err(BrokerError::Transport(
                "kite basket margin orders length mismatch".into(),
            ));
        }
        let per_leg = legs
            .iter()
            .map(|l| total(Some(l), "orders[].total"))
            .collect::<Result<Vec<_>, _>>()?;
        BasketMarginEstimate::try_new(initial, final_, per_leg)
    }

    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError> {
        let value = self.get_kite(&format!("/orders/{order_id}")).await?;
        let orders: Vec<KiteOrderData> = Self::kite_data(value)?;
        if let Some(last) = orders.last() {
            return Ok(mapping::order_status(&last.status));
        }
        Err(BrokerError::OrderNotFound(order_id.to_string()))
    }
}

/// Broker-native iceberg placement on the Kite `iceberg` order variety.
#[async_trait]
impl IcebergOrderExecutor for ZerodhaExecutor {
    async fn place_iceberg_order(
        &self,
        parent: OrderRequest,
        display_quantity: Quantity,
    ) -> Result<OrderAck, BrokerError> {
        // gap 0022: Kite MCX quantities are lots and the iceberg legs have no units->lots
        // conversion; sending units would oversize the order by the lot multiple. Fail closed.
        if parent.instrument.exchange() == tantra_core::Exchange::Mcx {
            return Err(BrokerError::InvalidRequest(format!(
                "zerodha iceberg orders are not supported on MCX ({})",
                parent.instrument.symbol()
            )));
        }
        let spec = self.spec_for(&parent.instrument);
        let form = Self::build_iceberg_payload_with_spec(
            &parent,
            display_quantity,
            &spec,
            self.validity_ttl_minutes,
        )?;
        let value = self
            .request_kite_traced(
                Method::POST,
                "/orders/iceberg",
                KiteBody::Form(form),
                parent.trace_context.as_ref(),
                Some(parent.client_order_id.as_uuid()),
            )
            .await?;
        let data: PlaceOrderData = Self::kite_data(value)?;
        Ok(OrderAck {
            order_id: data.order_id,
            client_order_id: parent.client_order_id,
            exchange_order_id: None,
            status: OrderStatus::New,
            timestamp: Utc::now(),
            correlation_id: parent.correlation_id,
            client_id: parent.client_id.clone(),
            trace_context: parent.trace_context,
        })
    }
}

/// Request body variants for Kite HTTP calls.
#[derive(Clone)]
enum KiteBody {
    Empty,
    Form(HashMap<&'static str, String>),
    Json(String),
}

/// Construct a Kite iceberg order payload: the regular form legs plus the
/// documented `iceberg_quantity` (per-leg visible quantity) and derived
/// `iceberg_legs` count (2..=50).
impl ZerodhaExecutor {
    pub fn build_iceberg_payload(
        req: &OrderRequest,
        display_quantity: Quantity,
    ) -> Result<HashMap<&'static str, String>, BrokerError> {
        let spec = InstrumentSpec::default_for(&req.instrument);
        Self::build_iceberg_payload_with_spec(req, display_quantity, &spec, None)
    }

    pub fn build_iceberg_payload_with_spec(
        req: &OrderRequest,
        display_quantity: Quantity,
        spec: &InstrumentSpec,
        validity_ttl_minutes: Option<u32>,
    ) -> Result<HashMap<&'static str, String>, BrokerError> {
        let mut form = Self::build_order_payload_with_spec(req, spec, validity_ttl_minutes)?;
        let legs = tantra_exec_core::validate_native_legs(req.quantity, display_quantity)?;
        form.insert("iceberg_legs", legs.to_string());
        form.insert(
            "iceberg_quantity",
            quantity_to_u32_exact(display_quantity.value())?.to_string(),
        );
        Ok(form)
    }
}

#[derive(Debug, serde::Deserialize)]
struct PlaceOrderData {
    order_id: String,
}

#[derive(Debug, serde::Deserialize)]
struct KiteTrade {
    trade_id: String,
    #[serde(default)]
    order_id: Option<String>,
    #[serde(default)]
    average_price: Option<Value>,
    #[serde(default)]
    quantity: Option<Value>,
    #[serde(default)]
    fill_timestamp: Option<String>,
    #[serde(default)]
    exchange_timestamp: Option<String>,
    #[serde(flatten)]
    fees: tantra_exec_core::WireFeeFields,
}

#[derive(Debug, serde::Deserialize)]
struct KiteOrderData {
    status: String,
}

#[derive(Debug, serde::Deserialize)]
struct KiteOrder {
    #[serde(default)]
    average_price: Option<Value>,
    order_id: String,
    #[serde(default)]
    exchange_order_id: Option<String>,
    #[serde(default)]
    tag: Option<String>,
    exchange: String,
    tradingsymbol: String,
    transaction_type: String,
    status: String,
    product: String,
    order_type: String,
    #[serde(default)]
    quantity: Option<Value>,
    #[serde(default)]
    filled_quantity: Option<Value>,
    #[serde(default)]
    price: Option<Value>,
    #[serde(default)]
    trigger_price: Option<Value>,
    #[serde(default)]
    order_timestamp: Option<String>,
    #[serde(default)]
    variety: Option<String>,
}

#[derive(Debug, serde::Deserialize)]
struct KitePositions {
    #[serde(default)]
    net: Vec<KitePosition>,
}

#[derive(Debug, serde::Deserialize)]
struct KitePosition {
    tradingsymbol: String,
    exchange: String,
    product: String,
    #[serde(default)]
    quantity: Option<Value>,
    #[serde(default)]
    average_price: Option<Value>,
    #[serde(default)]
    pnl: Option<Value>,
    #[serde(default)]
    last_price: Option<Value>,
}

#[derive(Debug, serde::Deserialize)]
struct KiteMarginSegment {
    #[serde(default)]
    available: HashMap<String, Value>,
    #[serde(default)]
    utilised: HashMap<String, Value>,
}
