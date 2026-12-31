//! Angel One SmartAPI 2.0 execution adapter.
//!
//! [`AngelOneExecutor`] is the [`BrokerExecutor`] implementation for the
//! Angel One SmartAPI 2.0 REST gateway (`https://apiconnect.angelone.in`).
//! It consumes [`SessionTokens`] produced by `tantra_exec_auth`'s
//! `AngelOneSmartLogin` flow (access token for REST, feed token for the
//! SmartStream order feed) or a rotating [`TokenProvider`], and speaks the
//! documented SmartAPI envelope (`status` / `message` / `errorcode` / `data`).
//!
//! Every outbound price, trigger and quantity is serialized as an exact
//! decimal string (`format_fixed_exact` / `quantity_to_u32_exact`) — no
//! floating point anywhere on the wire. The companion [`ws`] module provides
//! the SmartStream order-update feed.
//!
//! // stand-in for tantra-exec/docs/gaps/0001-angelone-adapter.md
//! // grouped under tantra-exec/docs/plans/0002-milestone3-adapter-completion.md

pub mod mapping;
pub mod ws;

pub use tantra_exec_auth::{AngelOneNetworkIdentity, NetworkIdentityError};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

use tantra_core::{
    CancelRequest, InstrumentId, ModifyRequest, Money, OrderAck, OrderRequest, OrderSide,
    OrderStatus, OrderType, OrderVariety, Price, Quantity, TimeInForce,
};
use tantra_exec_auth::tokens::SessionTokens;
use tantra_exec_auth::{StaticTokenProvider, TokenProvider};
use tantra_exec_core::decimal::{format_fixed_exact, quantity_to_u32_exact};
use tantra_exec_core::wire;
use tantra_exec_core::{
    BrokerError, BrokerExecutor, BrokerHealth, BrokerMargins, BrokerPosition, DecodedOrderTag,
    InstrumentSpec, OrderSnapshot, PositionSide, RateLimitedBroker, ValidatedOrder,
    resolve_venue_order_id,
};
use tantra_exec_core::{Product, ProductCodes};

/// Default SmartAPI 2.0 REST gateway.
pub const DEFAULT_BASE_URL: &str = "https://apiconnect.angelone.in";

const PLACE_ORDER_PATH: &str = "/rest/secure/angelbroking/order/v1/placeOrder";
const MODIFY_ORDER_PATH: &str = "/rest/secure/angelbroking/order/v1/modifyOrder";
const CANCEL_ORDER_PATH: &str = "/rest/secure/angelbroking/order/v1/cancelOrder";
const ORDER_BOOK_PATH: &str = "/rest/secure/angelbroking/order/v1/getOrderBook";
const POSITIONS_PATH: &str = "/rest/secure/angelbroking/order/v1/getPosition";
const RMS_PATH: &str = "/rest/secure/angelbroking/user/v1/getRMS";
const PROFILE_PATH: &str = "/rest/secure/angelbroking/user/v1/getProfile";

/// Angel One `ordertype` token for a canonical [`OrderType`].
pub fn order_type_token(order_type: &OrderType) -> &'static str {
    match order_type {
        OrderType::Market => "MARKET",
        OrderType::Limit(_) => "LIMIT",
        OrderType::StopLoss(_) => "STOPLOSS_MARKET",
        OrderType::StopLimit { .. } => "STOPLOSS_LIMIT",
    }
}

/// Exact 2-scale `price` / `triggerprice` legs for a canonical [`OrderType`].
///
/// `format_fixed_exact` rejects values that cannot be represented exactly at
/// two decimal places, so the returned strings are byte-exact on the wire.
fn order_price_legs(order_type: &OrderType) -> Result<(String, String), BrokerError> {
    Ok(match order_type {
        OrderType::Market => ("0.00".to_string(), "0.00".to_string()),
        OrderType::Limit(price) => (format_fixed_exact(price.value(), 2)?, "0.00".to_string()),
        OrderType::StopLoss(trigger) => {
            ("0.00".to_string(), format_fixed_exact(trigger.value(), 2)?)
        }
        OrderType::StopLimit { trigger, limit } => (
            format_fixed_exact(limit.value(), 2)?,
            format_fixed_exact(trigger.value(), 2)?,
        ),
    })
}

/// Build the SmartAPI `placeOrder` JSON payload for a canonical order using the
/// default [`InstrumentSpec`] for the exchange.
///
/// Prices and triggers are exact 2-scale decimal strings, quantity is a u32,
/// and the `symboltoken` falls back to the symbol when no token is attached.
/// Every placement carries the idempotent 20-char Base32 correlation `tag`
/// derived from [`OrderRequest::client_order_id`].
pub fn build_order_payload(req: &OrderRequest) -> Result<Value, BrokerError> {
    let spec = InstrumentSpec::default_for(&req.instrument);
    build_order_payload_with_spec(req, &spec)
}

/// Build the SmartAPI `placeOrder` JSON payload validated against `spec`.
pub fn build_order_payload_with_spec(
    req: &OrderRequest,
    spec: &InstrumentSpec,
) -> Result<Value, BrokerError> {
    let validated = ValidatedOrder::validate(req.clone(), spec)?;
    build_validated_order_payload(&validated)
}

fn build_validated_order_payload(validated: &ValidatedOrder) -> Result<Value, BrokerError> {
    let req = validated.as_request();
    let quantity = validated.quantity_u32();
    let ordertype = order_type_token(&req.order_type);
    let (price, triggerprice) = order_price_legs(&req.order_type)?;
    let transactiontype = match &req.side {
        OrderSide::Buy => "BUY",
        OrderSide::Sell => "SELL",
    };
    let duration = match &req.tif {
        TimeInForce::Day => "DAY",
        TimeInForce::Ioc => "IOC",
        TimeInForce::Gtc | TimeInForce::Ttl { .. } => {
            return Err(BrokerError::InvalidRequest(
                "TimeInForce::Gtc/Ttl is not supported by Angel One SmartAPI; use Day or Ioc"
                    .into(),
            ));
        }
    };
    let symboltoken = req
        .instrument
        .token()
        .map(str::to_string)
        .unwrap_or_else(|| req.instrument.symbol().to_string());

    let mut payload = serde_json::json!({
        "variety": "NORMAL",
        "tradingsymbol": req.instrument.symbol(),
        "symboltoken": symboltoken,
        "exchange": req.instrument.exchange().as_str(),
        "transactiontype": transactiontype,
        "ordertype": ordertype,
        "producttype": req.product.require_token("angelone")?,
        "quantity": quantity,
        "price": price,
        "triggerprice": triggerprice,
        "disclosedquantity": "0",
        "duration": duration,
    });
    // `tag` (legacy key) and SmartAPI's documented `ordertag`: the 20-char
    // Base32 form of `client_order_id`, echoed back in the order book.
    let wire_tag = validated.wire_tag_for_broker("angelone");
    payload["ordertag"] = Value::String(wire_tag.clone());
    payload["tag"] = Value::String(wire_tag);
    Ok(payload)
}

/// Map a SmartAPI envelope-level rejection (`status != true`) to a
/// [`BrokerError`]: auth/session problems become [`BrokerError::Auth`], rate
/// messages become [`BrokerError::RateLimited`], everything else is a
/// rejection.
fn map_envelope_error(message: &str, errorcode: &str) -> BrokerError {
    let needle = format!("{message} {errorcode}").to_lowercase();
    if needle.contains("401")
        || needle.contains("403")
        || needle.contains("token")
        || needle.contains("unauthor")
        || needle.contains("session")
        || needle.contains("login")
    {
        BrokerError::Auth(message.to_string())
    } else if needle.contains("429") || needle.contains("rate") || needle.contains("too many") {
        BrokerError::RateLimited(message.to_string())
    } else {
        BrokerError::Rejected(message.to_string())
    }
}

/// True when a cancel failure means the order was already cancelled (idempotent
/// success per the adapter contract).
fn is_already_cancelled(err: &BrokerError) -> bool {
    let BrokerError::Rejected(message) = err else {
        return false;
    };
    let needle = message.to_lowercase();
    (needle.contains("already") && needle.contains("cancel"))
        || needle.contains("cannot be cancelled")
}

/// Map a cancel failure: unknown orders become [`BrokerError::OrderNotFound`],
/// everything else passes through.
/// SmartAPI `variety` token for cancel/modify; defaults to `NORMAL`.
fn angel_variety(variety: Option<OrderVariety>) -> Result<&'static str, BrokerError> {
    match variety {
        None | Some(OrderVariety::Regular) => Ok("NORMAL"),
        Some(OrderVariety::Amo) => Ok("AMO"),
        Some(other) => Err(BrokerError::InvalidRequest(format!(
            "angelone does not support order variety {other:?} on cancel/modify"
        ))),
    }
}

fn map_cancel_error(order_id: &str, err: BrokerError) -> BrokerError {
    let not_found = match &err {
        BrokerError::Rejected(message) => {
            let needle = message.to_lowercase();
            needle.contains("not found")
                || needle.contains("invalid order")
                || needle.contains("no such order")
        }
        _ => false,
    };
    if not_found {
        BrokerError::OrderNotFound(order_id.to_string())
    } else {
        err
    }
}

/// Build a canonical [`InstrumentId`] from a REST record's exchange /
/// tradingsymbol / symboltoken fields.
fn instrument_from_json(row: &Value) -> Result<InstrumentId, BrokerError> {
    let exchange = mapping::exchange(
        row.get("exchange")
            .and_then(Value::as_str)
            .unwrap_or_default(),
    );
    let symbol = row
        .get("tradingsymbol")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_uppercase();
    let mut instrument = InstrumentId::try_new(exchange, symbol)
        .map_err(|e| BrokerError::Transport(format!("invalid angelone instrument: {e}")))?;
    if let Some(token) = row.get("symboltoken").and_then(Value::as_str) {
        instrument = instrument.with_token(token.to_string());
    }
    Ok(instrument)
}

fn row_quantity(row: &Value, field: &str) -> Result<Quantity, BrokerError> {
    row.get(field)
        .and_then(wire::quantity_from_json)
        .ok_or_else(|| {
            let order_id = row.get("orderid").and_then(Value::as_str).unwrap_or("?");
            BrokerError::Transport(format!("angelone order row {order_id} missing {field}"))
        })
}

/// Decode one order-book record into an [`OrderSnapshot`].
fn parse_order_snapshot(row: &Value) -> Result<OrderSnapshot, BrokerError> {
    let raw_tag = row
        .get("ordertag")
        .or_else(|| row.get("tag"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let client_order_id = raw_tag
        .as_deref()
        .and_then(DecodedOrderTag::decode)
        .and_then(|decoded| decoded.exact_uuid());
    Ok(OrderSnapshot {
        average_price: row
            .get("averageprice")
            .and_then(wire::price_from_json)
            .filter(|p| !p.value().is_zero()),
        order_id: row
            .get("orderid")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        client_order_id,
        exchange_order_id: row
            .get("exchorderid")
            .and_then(Value::as_str)
            .map(str::to_string),
        tag: raw_tag,
        instrument: instrument_from_json(row)?,
        side: mapping::order_side(
            row.get("transactiontype")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        ),
        order_type: mapping::order_type(
            row.get("ordertype")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            row.get("price").cloned(),
            row.get("triggerprice").cloned(),
        )?,
        quantity: row_quantity(row, "quantity")?,
        filled_quantity: row_quantity(row, "filledquantity")?,
        price: row.get("price").and_then(wire::price_from_json),
        trigger_price: row.get("triggerprice").and_then(wire::price_from_json),
        status: mapping::order_status(
            row.get("status")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        ),
        product: row
            .get("producttype")
            .and_then(Value::as_str)
            .and_then(Product::from_angelone),
        timestamp: row
            .get("orderentertime")
            .or_else(|| row.get("updatetime"))
            .and_then(Value::as_str)
            .and_then(wire::parse_broker_ist_datetime)
            .unwrap_or_else(Utc::now),
    })
}

/// Angel One SmartAPI 2.0 [`BrokerExecutor`].
///
/// All REST calls carry the SmartAPI header set built from the authenticated
/// session tokens (or rotating [`TokenProvider`]) and static credentials; the
/// wire envelope is decoded to [`BrokerError`] on application-level rejections.
pub struct AngelOneExecutor {
    client: reqwest::Client,
    base_url: String,
    access_token: tantra_core::SecretString,
    feed_token: Option<tantra_core::SecretString>,
    token_provider: Arc<dyn TokenProvider>,
    instrument_specs: HashMap<InstrumentId, InstrumentSpec>,
    client_code: String,
    api_key: String,
    expires_at: DateTime<Utc>,
    identity: AngelOneNetworkIdentity,
}

impl std::fmt::Debug for AngelOneExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AngelOneExecutor")
            .field("base_url", &self.base_url)
            .field("access_token", &"[REDACTED]")
            .field(
                "feed_token",
                &self.feed_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("client_code", &self.client_code)
            .field("api_key", &self.api_key)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

impl AngelOneExecutor {
    /// Request timeout applied to every REST call.
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

    /// Build the executor from a SmartAPI session plus the static credentials.
    ///
    /// The session is obtained from `tantra_exec_auth::login::AngelOneSmartLogin`
    /// (the login flow itself lives there); this constructor consumes the
    /// resulting [`SessionTokens`] — `access_token` for REST and `feed_token`
    /// for the SmartStream order feed — and records the session expiry so
    /// callers can decide when to re-run the login flow.
    ///
    /// `identity` is the validated client network identity sent in the
    /// `X-ClientLocalIP` / `X-ClientPublicIP` / `X-MACAddress` headers; live
    /// callers obtain it from [`AngelOneNetworkIdentity::from_env`].
    pub fn new(
        client_code: impl Into<String>,
        api_key: impl Into<String>,
        tokens: &SessionTokens,
        identity: AngelOneNetworkIdentity,
    ) -> Self {
        let provider: Arc<dyn TokenProvider> = Arc::new(StaticTokenProvider::new(
            tokens.access_token.expose_secret(),
        ));
        Self {
            client: tantra_exec_auth::egress::build_http_client(
                &tantra_core::EgressConfig::default(),
                Self::REQUEST_TIMEOUT,
            )
            .expect("reqwest client builds without a TLS backend failure"),
            base_url: DEFAULT_BASE_URL.to_string(),
            access_token: tokens.access_token.clone(),
            feed_token: tokens.feed_token.clone(),
            token_provider: provider,
            instrument_specs: HashMap::new(),
            client_code: client_code.into(),
            api_key: api_key.into(),
            expires_at: tokens.expires_at,
            identity,
        }
    }

    /// Build the executor backed by a rotating [`TokenProvider`].
    pub fn with_token_provider(
        client_code: impl Into<String>,
        api_key: impl Into<String>,
        token_provider: Arc<dyn TokenProvider>,
        identity: AngelOneNetworkIdentity,
    ) -> Self {
        Self {
            client: tantra_exec_auth::egress::build_http_client(
                &tantra_core::EgressConfig::default(),
                Self::REQUEST_TIMEOUT,
            )
            .expect("reqwest client builds without a TLS backend failure"),
            base_url: DEFAULT_BASE_URL.to_string(),
            access_token: tantra_core::SecretString::new(""),
            feed_token: None,
            token_provider,
            instrument_specs: HashMap::new(),
            client_code: client_code.into(),
            api_key: api_key.into(),
            expires_at: Utc::now(),
            identity,
        }
    }

    /// Point the executor at a different gateway root (tests / proxies).
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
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

    /// Feed token for the SmartStream order feed.
    pub fn feed_token(&self) -> Option<&str> {
        self.feed_token
            .as_ref()
            .map(tantra_core::SecretString::expose_secret)
    }

    /// SmartAPI sessions expire at 03:30 IST on the next run; this exposes the
    /// recorded expiry so the caller can re-login in time.
    pub fn expires_at(&self) -> DateTime<Utc> {
        self.expires_at
    }

    /// Whether the SmartAPI session has passed its documented expiry
    /// (recorded from the issuing login flow).
    pub fn is_session_expired(&self, now: DateTime<Utc>) -> bool {
        now >= self.expires_at
    }

    /// Wrap the executor in a token-bucket rate limiter using the verified
    /// Angel One rate-limit preset.
    pub fn rate_limited(self) -> Result<RateLimitedBroker<Self>, BrokerError> {
        RateLimitedBroker::preset(self)
    }

    /// Build a request with the documented SmartAPI header set.
    fn request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
        access_token: &str,
    ) -> reqwest::RequestBuilder {
        let _ = &self.access_token;
        let mut builder = self
            .client
            .request(method, format!("{}{}", self.base_url, path))
            .bearer_auth(access_token)
            .header("X-ClientCode", &self.client_code)
            .header("X-ApiKey", &self.api_key)
            .header("X-SourceID", "WEB")
            .header("X-UserType", "USER");
        for (name, value) in self.identity.headers() {
            builder = builder.header(name, value);
        }
        if let Some(body) = body {
            builder = builder
                .header("Content-Type", "application/json")
                .json(&body);
        }
        builder
    }

    /// Execute a SmartAPI call and return the decoded `data` field.
    ///
    /// HTTP 401/403/429 map to auth / rate-limit errors with single-flight token
    /// refresh + one retry; a non-`true` envelope `status` maps through
    /// [`map_envelope_error`].
    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, BrokerError> {
        self.call_with_idempotency(method, path, body, None).await
    }

    async fn call_with_idempotency(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
        ambiguous_on_io_err: Option<Uuid>,
    ) -> Result<Value, BrokerError> {
        let tokens = self
            .token_provider
            .current()
            .await
            .map_err(|e| BrokerError::Auth(format!("angelone token provider failed: {e}")))?;
        let first_token = tokens.access_token.expose_secret().to_string();

        match self
            .send_once(
                method.clone(),
                path,
                body.clone(),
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
                        self.send_once(method, path, body, ambiguous_on_io_err, &next_token)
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

    /// Resolve a placement whose 200 response carried no `orderid` by looking
    /// the order up in the order book by its `ordertag`.
    ///
    /// Not found (or order book unavailable) is an ambiguous outcome
    /// ([`BrokerError::OutcomeUnknown`]): the order may or may not be live, so
    /// it is neither reported as success nor blindly retried.
    async fn reconcile_placement(
        &self,
        wire_tag: &str,
        client_order_id: Uuid,
    ) -> Result<String, BrokerError> {
        let book = self
            .fetch_order_book()
            .await
            .map_err(|e| BrokerError::OutcomeUnknown {
                client_order_id,
                message: format!("angelone placeOrder returned no orderid; order book failed: {e}"),
            })?;
        book.into_iter()
            .find(|snapshot| {
                !snapshot.order_id.is_empty() && snapshot.tag.as_deref() == Some(wire_tag)
            })
            .map(|snapshot| snapshot.order_id)
            .ok_or_else(|| BrokerError::OutcomeUnknown {
                client_order_id,
                message: "angelone placeOrder returned no orderid and no order with the \
                          ordertag is in the order book"
                    .into(),
            })
    }

    async fn send_once(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
        ambiguous_on_io_err: Option<Uuid>,
        access_token: &str,
    ) -> Result<Value, BrokerError> {
        let response = match self.request(method, path, body, access_token).send().await {
            Ok(resp) => resp,
            Err(e) => {
                if e.is_connect() {
                    return Err(BrokerError::Transport(format!(
                        "angelone {path} transport: {e}"
                    )));
                }
                if e.is_builder() {
                    return Err(BrokerError::InvalidRequest(format!(
                        "angelone {path} request: {e}"
                    )));
                }
                if let Some(client_order_id) = ambiguous_on_io_err {
                    return Err(BrokerError::OutcomeUnknown {
                        client_order_id,
                        message: format!("angelone {path} post-send error: {e}"),
                    });
                }
                return Err(BrokerError::Transport(format!(
                    "angelone {path} transport: {e}"
                )));
            }
        };
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|e| match ambiguous_on_io_err {
                Some(client_order_id) => BrokerError::OutcomeUnknown {
                    client_order_id,
                    message: format!("angelone {path} read: {e}"),
                },
                None => BrokerError::Transport(format!("angelone {path} read: {e}")),
            })?;
        let text = String::from_utf8_lossy(&bytes);

        if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
            return Err(BrokerError::Auth(format!(
                "angelone session token rejected (HTTP {})",
                status.as_u16()
            )));
        }
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(BrokerError::RateLimited(
                "angelone rate limited (HTTP 429)".into(),
            ));
        }
        if !status.is_success() {
            let message = serde_json::from_str::<Value>(&text)
                .ok()
                .and_then(|v| v.get("message").and_then(Value::as_str).map(str::to_string))
                .unwrap_or_else(|| format!("angelone {path} HTTP {}", status.as_u16()));
            return Err(BrokerError::Rejected(message));
        }

        if ambiguous_on_io_err.is_some() && text.trim().is_empty() {
            // Placement acknowledged with an empty 200 body: no `orderid`, so
            // the caller reconciles through the order book (`ordertag`).
            return Ok(Value::Null);
        }
        let envelope: Value = serde_json::from_str(&text)
            .map_err(|e| BrokerError::Transport(format!("angelone {path} envelope decode: {e}")))?;
        let ok = envelope
            .get("status")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !ok {
            let message = envelope
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("angelone request rejected")
                .to_string();
            let errorcode = envelope
                .get("errorcode")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            return Err(map_envelope_error(&message, &errorcode));
        }
        Ok(envelope.get("data").cloned().unwrap_or(Value::Null))
    }
}

#[async_trait]
impl BrokerExecutor for AngelOneExecutor {
    fn name(&self) -> &str {
        "angelone"
    }

    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        match self.call(reqwest::Method::GET, PROFILE_PATH, None).await {
            Ok(data) => {
                let clientcode = data
                    .get("clientcode")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if clientcode.is_empty() {
                    Ok(BrokerHealth {
                        broker: "angelone".into(),
                        session_valid: false,
                        authenticated_user: None,
                        latency: None,
                        detail: "angelone profile returned no clientcode".into(),
                    })
                } else {
                    Ok(BrokerHealth {
                        broker: "angelone".into(),
                        session_valid: true,
                        authenticated_user: Some(clientcode.to_string()),
                        latency: None,
                        detail: "angelone profile ok".into(),
                    })
                }
            }
            Err(err) => Ok(BrokerHealth {
                broker: "angelone".into(),
                session_valid: false,
                authenticated_user: None,
                latency: None,
                detail: err.to_string(),
            }),
        }
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        let spec = self.spec_for(&req.instrument);
        let validated = ValidatedOrder::validate(req, &spec)?;
        self.place_validated_order(validated).await
    }

    async fn place_validated_order(&self, order: ValidatedOrder) -> Result<OrderAck, BrokerError> {
        let payload = build_validated_order_payload(&order)?;
        let wire_tag = order.wire_tag_for_broker("angelone");
        let req = order.into_inner();
        let data = self
            .call_with_idempotency(
                reqwest::Method::POST,
                PLACE_ORDER_PATH,
                Some(payload),
                Some(req.client_order_id.as_uuid()),
            )
            .await?;
        let order_id = match data.get("orderid").and_then(Value::as_str) {
            Some(id) if !id.is_empty() => id.to_string(),
            _ => {
                self.reconcile_placement(&wire_tag, req.client_order_id.as_uuid())
                    .await?
            }
        };
        let ack = OrderAck {
            order_id,
            client_order_id: req.client_order_id,
            exchange_order_id: None,
            status: OrderStatus::New,
            timestamp: Utc::now(),
            correlation_id: req.correlation_id,
            client_id: req.client_id.clone(),
            trace_context: req.trace_context,
        };
        tracing::debug!(order_id = %ack.order_id, "angelone order placed");
        Ok(ack)
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<(), BrokerError> {
        req.validate()
            .map_err(|e| BrokerError::InvalidRequest(e.to_string()))?;
        if req.leg.is_some() {
            return Err(BrokerError::InvalidRequest(
                "angelone cancel does not support the `leg` field".into(),
            ));
        }
        let variety = angel_variety(req.variety)?;
        let order_id =
            resolve_venue_order_id(self, req.order_id.as_ref(), req.client_order_id).await?;
        let order_id = order_id.as_str();
        let payload = serde_json::json!({ "variety": variety, "orderid": order_id });
        match self
            .call(reqwest::Method::POST, CANCEL_ORDER_PATH, Some(payload))
            .await
        {
            Ok(_) => Ok(()),
            Err(err) if is_already_cancelled(&err) => Ok(()),
            Err(err) => Err(map_cancel_error(order_id, err)),
        }
    }

    async fn modify_order(&self, req: &ModifyRequest) -> Result<OrderAck, BrokerError> {
        req.validate()
            .map_err(|e| BrokerError::InvalidRequest(e.to_string()))?;
        if req.leg.is_some() {
            return Err(BrokerError::InvalidRequest(
                "angelone modify does not support the `leg` field".into(),
            ));
        }
        if req.new_disclosed_qty.is_some() {
            return Err(BrokerError::InvalidRequest(
                "angelone modify does not support new_disclosed_qty".into(),
            ));
        }
        let variety = angel_variety(req.variety)?;
        let duration = match req.new_tif {
            None | Some(TimeInForce::Day) => "DAY",
            Some(TimeInForce::Ioc) => "IOC",
            Some(other) => {
                return Err(BrokerError::InvalidRequest(format!(
                    "angelone modify does not support new_tif {other:?}"
                )));
            }
        };
        let order_id =
            resolve_venue_order_id(self, req.order_id.as_ref(), req.client_order_id).await?;
        let order_id = order_id.as_str();
        // Read-then-patch: reuse the current order legs, overriding the legs
        // being modified.
        let current = self
            .fetch_order_book()
            .await?
            .into_iter()
            .find(|snapshot| snapshot.order_id == order_id)
            .ok_or_else(|| BrokerError::OrderNotFound(order_id.to_string()))?;
        let (eff_type, base_price, base_trigger) = match req.new_order_type {
            Some(ot) => (ot, ot.limit_price(), ot.trigger_price()),
            None => (current.order_type, current.price, current.trigger_price),
        };
        let new_price = req.new_price;
        let new_quantity = req.new_qty;
        let price = match new_price.or(base_price) {
            Some(p) => p,
            // A genuine zero price is only valid for MARKET orders.
            None if matches!(eff_type, OrderType::Market | OrderType::StopLoss(_)) => Price::ZERO,
            None => {
                return Err(BrokerError::InvalidRequest(format!(
                    "angelone order {order_id} has no price to modify"
                )));
            }
        };
        let trigger = match req.new_trigger_price.or(base_trigger) {
            Some(t) => t,
            None if matches!(
                eff_type,
                OrderType::StopLoss(_) | OrderType::StopLimit { .. }
            ) =>
            {
                return Err(BrokerError::InvalidRequest(format!(
                    "angelone order {order_id} has no trigger price to modify"
                )));
            }
            // Non-trigger types carry the "0" wire convention for triggerprice.
            None => Price::ZERO,
        };
        let quantity = new_quantity.unwrap_or(current.quantity);
        // The modify keeps the order's own product; an order the broker reports without one is
        // refused rather than sent as delivery (gap 0020).
        let product = current.product.ok_or_else(|| {
            BrokerError::InvalidRequest(format!(
                "angelone order {order_id} has no product; refusing to modify it"
            ))
        })?;
        let symboltoken = current
            .instrument
            .token()
            .map(str::to_string)
            .unwrap_or_else(|| current.instrument.symbol().to_string());

        let payload = serde_json::json!({
            "variety": variety,
            "orderid": order_id,
            "ordertype": order_type_token(&eff_type),
            "producttype": product.require_token("angelone")?,
            "quantity": quantity_to_u32_exact(quantity.value())?,
            "price": format_fixed_exact(price.value(), 2)?,
            "triggerprice": format_fixed_exact(trigger.value(), 2)?,
            "tradingsymbol": current.instrument.symbol(),
            "symboltoken": symboltoken,
            "exchange": current.instrument.exchange().as_str(),
            "duration": duration,
        });
        let data = self
            .call(reqwest::Method::POST, MODIFY_ORDER_PATH, Some(payload))
            .await?;
        let new_order_id = data
            .get("orderid")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| {
                BrokerError::InvalidRequest("angelone modifyOrder returned no orderid".into())
            })?;
        Ok(OrderAck::new(
            new_order_id,
            req.client_order_id
                .map(|c| c.as_uuid())
                .unwrap_or_else(uuid::Uuid::nil),
            OrderStatus::New,
            Utc::now(),
        ))
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        let data = self
            .call(reqwest::Method::GET, ORDER_BOOK_PATH, None)
            .await?;
        let rows = data.as_array().ok_or_else(|| {
            BrokerError::Transport("angelone order book data is not an array".into())
        })?;
        rows.iter().map(parse_order_snapshot).collect()
    }

    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        let data = self
            .call(reqwest::Method::GET, POSITIONS_PATH, None)
            .await?;
        let rows = data
            .as_array()
            .ok_or_else(|| {
                BrokerError::Transport("angelone positions data is not an array".into())
            })?
            .as_slice();
        rows.iter()
            .map(|row| {
                let instrument = instrument_from_json(row)?;
                let sym = row
                    .get("tradingsymbol")
                    .and_then(Value::as_str)
                    .unwrap_or("?");
                let quantity = row
                    .get("quantity")
                    .and_then(wire::decimal_from_json)
                    .ok_or_else(|| {
                        BrokerError::Transport(format!("angelone position {sym} missing quantity"))
                    })?;
                let abs_quantity = Quantity::try_new(quantity.abs()).map_err(|e| {
                    BrokerError::Transport(format!("angelone position {sym} invalid quantity: {e}"))
                })?;
                let average_price = row
                    .get("avgprice")
                    .and_then(wire::price_from_json)
                    .ok_or_else(|| {
                        BrokerError::Transport(format!("angelone position {sym} missing avgprice"))
                    })?;
                let side = if quantity.is_sign_negative() {
                    PositionSide::Short
                } else if quantity.is_zero() {
                    PositionSide::Flat
                } else {
                    PositionSide::Long
                };
                Ok(BrokerPosition {
                    instrument,
                    product: row
                        .get("producttype")
                        .and_then(Value::as_str)
                        .and_then(Product::from_angelone)
                        .unwrap_or(Product::Delivery),
                    side,
                    quantity: abs_quantity,
                    average_price,
                    realized_pnl: Some(Money::inr(
                        row.get("realised")
                            .and_then(wire::decimal_from_json)
                            .unwrap_or(rust_decimal::Decimal::ZERO),
                    )),
                    last_price: row.get("ltp").and_then(wire::price_from_json),
                })
            })
            .collect()
    }

    async fn fetch_margins(&self) -> Result<BrokerMargins, BrokerError> {
        let data = self.call(reqwest::Method::GET, RMS_PATH, None).await?;
        let object = data.as_object().ok_or_else(|| {
            BrokerError::Transport("angelone getRMS data is not an object".into())
        })?;
        let money = |keys: &[&str]| -> Option<Money> {
            keys.iter()
                .find_map(|key| object.get(*key).and_then(wire::decimal_from_json))
                .map(Money::inr)
        };
        let available_cash = money(&["availablecash"]).ok_or_else(|| {
            BrokerError::Transport("angelone getRMS data missing availablecash".into())
        })?;
        Ok(BrokerMargins {
            available_cash,
            used_margin: money(&["utiliseddebits", "marginused"]).unwrap_or_else(Money::zero_inr),
            collateral: money(&["collateral"]).unwrap_or_else(Money::zero_inr),
        })
    }

    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError> {
        let book = self.fetch_order_book().await?;
        book.into_iter()
            .find(|snapshot| snapshot.order_id == order_id)
            .map(|snapshot| snapshot.status)
            .ok_or_else(|| BrokerError::OrderNotFound(order_id.to_string()))
    }
}
