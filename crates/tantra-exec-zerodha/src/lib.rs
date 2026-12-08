//! Zerodha (Kite Connect v3) execution adapter.
//!
//! M2 full surface:
//! - REST: place/modify/cancel, order book, positions, margins — with exact
//!   [`rust_decimal::Decimal`] decoding of broker JSON (exchange floats never
//!   reach the domain layer; serde_json's shortest round-trip text keeps
//!   rupee/paise values exact).
//! - Postback checksum/decoding (always built); the axum webhook listener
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
    KitePostback, PostbackConfig, decode_postback_payload, postback_checksum,
    verify_postback_checksum,
};
#[cfg(feature = "postback-listener")]
pub use postback_listener::PostbackListener;
pub use ticker::{
    KiteTickerOrderStream, KiteTickerOrderUpdate, TICKER_WS_URL, TickerConnectConfig,
    parse_order_update_frame, spawn_order_updates, spawn_order_updates_with,
};

use async_trait::async_trait;
use chrono::Utc;
use reqwest::Method;
use reqwest::header::{HeaderMap, HeaderValue};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use uuid::Uuid;

use tantra_core::{
    InstrumentId, Money, OrderAck, OrderRequest, OrderSide, OrderStatus, OrderType, Price,
    Quantity, TimeInForce,
};
use tantra_exec_core::BasketMarginEstimate;
use tantra_exec_core::decimal::{format_fixed_exact, quantity_to_u32_exact};
use tantra_exec_core::wire;
use tantra_exec_core::{
    BrokerError, BrokerExecutor, BrokerHealth, BrokerMargins, BrokerPosition, BrokerRateCatalog,
    DecodedOrderTag, IcebergOrderExecutor, OrderSnapshot, OrderTag, PositionSide, Product,
    ProductCodes, RateLimitedBroker,
};

/// Zerodha Kite Connect execution adapter.
pub struct ZerodhaExecutor {
    /// Zerodha API key
    pub api_key: String,
    /// User session access token
    pub access_token: tantra_core::SecretString,
    /// Base URL (configurable for testing)
    pub base_url: String,
    /// Default product used when an order carries no explicit taxonomy choice
    pub product: Product,
    client: reqwest::Client,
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
        Self {
            api_key: api_key.into(),
            access_token: tantra_core::SecretString::new(access_token),
            base_url: base_url.into(),
            product: Product::Delivery,
            client: reqwest::Client::builder()
                .timeout(Self::REQUEST_TIMEOUT)
                .build()
                .expect("reqwest client builds without a TLS backend failure"),
        }
    }

    /// Override the default product taxonomy for orders placed through this adapter.
    pub fn with_product(mut self, product: Product) -> Self {
        self.product = product;
        self
    }

    /// Override the HTTP request timeout applied to REST calls.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .expect("reqwest client builds without a TLS backend failure");
        self
    }

    /// Wrap with the Kite Connect rate-limit preset (order bucket 3/s burst 3,
    /// general bucket 10/s per official Kite Connect limits).
    pub fn rate_limited(self) -> Result<RateLimitedBroker<Self>, BrokerError> {
        RateLimitedBroker::with_config(self, BrokerRateCatalog::for_broker("zerodha"))
    }

    fn auth_headers(&self) -> Result<HeaderMap, BrokerError> {
        let mut headers = HeaderMap::new();
        headers.insert("X-Kite-Version", HeaderValue::from_static("3"));
        let auth_str = format!(
            "token {}:{}",
            self.api_key,
            self.access_token.expose_secret()
        );
        let auth_val = HeaderValue::from_str(&auth_str)
            .map_err(|e| BrokerError::Auth(format!("invalid auth header: {e}")))?;
        headers.insert(reqwest::header::AUTHORIZATION, auth_val);
        Ok(headers)
    }

    /// Convert canonical [`OrderRequest`] into a Zerodha form payload.
    ///
    /// All numeric fields are exact decimal strings with explicit scale:
    /// prices and trigger prices at scale 2 (paise), quantities as positive
    /// integral share counts. Misaligned values are rejected, never rounded.
    pub fn build_order_payload(
        req: &OrderRequest,
        product: Product,
    ) -> Result<HashMap<&'static str, String>, BrokerError> {
        let quantity = quantity_to_u32_exact(req.quantity.value())?;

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
        form.insert("product", product.require_token("zerodha")?.to_string());

        let validity = match req.tif {
            TimeInForce::Day => "DAY",
            TimeInForce::Ioc => "IOC",
            TimeInForce::Gtc => "TTL",
        };
        form.insert("validity", validity.to_string());
        // Carry idempotent 20-char Base32 client_order_id correlation tag within
        // Kite's 20-character alphanumeric tag limit.
        form.insert("tag", OrderTag::from_request(req).wire_tag_20());

        Ok(form)
    }

    /// Build the Kite `/margins/basket` JSON body: one object per order with
    /// exact decimal prices (never routed through floating point).
    pub fn build_basket_margin_body(
        orders: &[OrderRequest],
        product: Product,
    ) -> Result<String, BrokerError> {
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
            let f = Self::build_order_payload(o, product)?;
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

    /// Send a Kite request and return the parsed JSON body.
    ///
    /// Transport and envelope errors are mapped through [`map_kite_error`];
    /// non-JSON replies (gateway maintenance pages) become Transport errors.
    async fn request_kite(
        &self,
        method: Method,
        path: &str,
        body: KiteBody,
    ) -> Result<Value, BrokerError> {
        self.request_kite_traced(method, path, body, None, None)
            .await
    }

    /// Instrumented HTTP dispatch attaching OpenTelemetry span, W3C `traceparent`,
    /// and exporting Prometheus latency metrics.
    async fn request_kite_traced(
        &self,
        method: Method,
        path: &str,
        body: KiteBody,
        trace_context: Option<&tantra_core::TraceContext>,
        ambiguous_on_io_err: Option<Uuid>,
    ) -> Result<Value, BrokerError> {
        let span = tracing::info_span!(
            "broker_http_request",
            broker = "zerodha",
            endpoint = path,
            http.method = %method,
            http.status_code = tracing::field::Empty,
        );
        let _guard = span.enter();

        let mut headers = self.auth_headers()?;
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
///
/// Kite surfaces both an HTTP status and an `error_type` literal; both carry
/// signal (429 with `TooManyRequests`, session expiry with `TokenException`,
/// gateway outages with `NetworkException`).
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

/// Map the Kite margin product token to the canonical taxonomy, defaulting
/// unmapped tokens (`BO` verkettet specials, carry products) to CNC delivery.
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
        let form = Self::build_order_payload(&req, self.product)?;
        let value = self
            .request_kite_traced(
                Method::POST,
                "/orders/regular",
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
            client_id: req.client_id.clone(),
            trace_context: req.trace_context,
        })
    }

    async fn modify_order(
        &self,
        order_id: &str,
        new_price: Option<Price>,
        new_quantity: Option<Quantity>,
    ) -> Result<OrderAck, BrokerError> {
        // Kite v3 modifies carry only the changed legs; build the exact form.
        let mut form: HashMap<&'static str, String> = HashMap::new();
        if let Some(p) = new_price {
            form.insert("price", format_fixed_exact(p.value(), 2)?);
        }
        if let Some(q) = new_quantity {
            form.insert("quantity", quantity_to_u32_exact(q.value())?.to_string());
        }
        if form.is_empty() {
            return Err(BrokerError::InvalidRequest(
                "modify_order requires a new price or quantity".into(),
            ));
        }
        let value = self
            .request_kite(
                Method::PUT,
                &format!("/orders/regular/{order_id}"),
                KiteBody::Form(form),
            )
            .await?;
        let data: PlaceOrderData = Self::kite_data(value)?;
        Ok(OrderAck::new(
            data.order_id,
            uuid::Uuid::nil(),
            OrderStatus::New,
            Utc::now(),
        ))
    }

    async fn cancel_order(&self, order_id: &str) -> Result<(), BrokerError> {
        let path = format!("/orders/regular/{order_id}");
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
                let instrument =
                    InstrumentId::try_new(mapping::exchange(&o.exchange), o.tradingsymbol.clone())
                        .map_err(|e| {
                            BrokerError::Transport(format!("invalid zerodha instrument: {e}"))
                        })?;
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

    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        let value = self.get_kite("/portfolio/positions").await?;
        let data: KitePositions = Self::kite_data(value)?;
        data.net
            .into_iter()
            .map(|p| {
                let instrument =
                    InstrumentId::try_new(mapping::exchange(&p.exchange), p.tradingsymbol.clone())
                        .map_err(|e| {
                            BrokerError::Transport(format!("invalid zerodha instrument: {e}"))
                        })?;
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
        let used_margin = equity
            .utilised
            .values()
            .filter_map(wire::decimal_from_json)
            .sum::<Decimal>();
        let collateral = equity
            .available
            .get("collateral")
            .and_then(wire::decimal_from_json)
            .unwrap_or(Decimal::ZERO);
        Ok(BrokerMargins {
            available_cash: Money::inr(available_cash),
            used_margin: Money::inr(used_margin),
            collateral: Money::inr(collateral),
        })
    }

    /// Estimate basket margin via Kite `POST /margins/basket`.
    ///
    /// Uses the executor's default `product` (like `place_order`).
    /// `consider_positions=true` lets Kite net existing positions, so the
    /// final margin can exceed or undercut the initial margin.
    async fn estimate_basket_margin(
        &self,
        orders: &[OrderRequest],
    ) -> Result<BasketMarginEstimate, BrokerError> {
        let body = Self::build_basket_margin_body(orders, self.product)?;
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
        let form = Self::build_iceberg_payload(&parent, self.product, display_quantity)?;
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
        product: Product,
        display_quantity: Quantity,
    ) -> Result<HashMap<&'static str, String>, BrokerError> {
        let mut form = Self::build_order_payload(req, product)?;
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
