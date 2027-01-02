//! DhanHQ v2 execution adapter (tantra-exec gap 0021, root plan 0039).
//!
//! Implements [`BrokerExecutor`] for DhanHQ v2:
//! - `/v2/orders` (with 25-char `correlationId` and `SL-M` -> `STOP_LOSS` MPP snapping)
//! - `/v2/super/orders` (`OrderVariety::SuperBracket`) and `/v2/forever/orders` (`OrderVariety::ForeverGtt`)
//! - `/v2/holdings`, `/v2/positions[/convert]`, `/v2/trades`
//! - `/v2/fundlimit` (handling Dhan's `"availabelBalance"` typo alongside `"availableBalance"`)
//! - `/v2/margincalculator/multi`
//! - `/v2/killswitch`
//! - HTTP 401 / `DH-904` / `DH-805` error classification
//! - `wss://api-order-update.dhan.co` order-update frame decoding

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use reqwest::Method;
use reqwest::header::{HeaderMap, HeaderValue};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tantra_core::{
    CancelRequest, ClientOrderId, Exchange, GttOrder, GttOrderSpec, GttStatus, GttTriggerKind,
    InstrumentId, MarginBreakdown, ModifyRequest, Money, OrderAck, OrderRequest, OrderSide,
    OrderStatus, OrderType, OrderVariety, PositionConvertRequest, Price, Quantity, SecretString,
    SuperOrderSpec, VenueOrderId,
};
use tantra_exec_auth::{StaticTokenProvider, TokenProvider};
use tantra_exec_core::decimal::quantity_to_u32_exact;
use tantra_exec_core::{
    BasketMarginEstimate, BrokerError, BrokerExecutor, BrokerHealth, BrokerHolding, BrokerMargins,
    BrokerPosition, BrokerTrade, OrderSnapshot, PositionSide, Product, SessionHealth,
    resolve_venue_order_id,
};
use uuid::Uuid;

/// Default DhanHQ v2 REST base URL.
pub const DHAN_API_BASE_URL: &str = "https://api.dhan.co";
/// DhanHQ v2 Order Update WebSocket URL.
pub const DHAN_ORDER_UPDATE_WS_URL: &str = "wss://api-order-update.dhan.co";

/// Encode a `Uuid` into a 25-character Dhan `correlationId` (prefix `T` + 24 hex chars).
#[must_use]
pub fn encode_dhan_correlation_id(id: Uuid) -> String {
    let hex = id.as_simple().to_string();
    format!("T{}", &hex[..24])
}

/// Exchange segment string on DhanHQ v2 wire.
#[must_use]
pub fn dhan_exchange_segment(exchange: Exchange) -> &'static str {
    match exchange {
        Exchange::Nse => "NSE_EQ",
        Exchange::Bse => "BSE_EQ",
        Exchange::Nfo => "NSE_FNO",
        Exchange::Cds => "NSE_CURRENCY",
        Exchange::Mcx => "MCX_COMM",
    }
}

fn parse_dhan_exchange(seg: &str) -> Exchange {
    match seg {
        "BSE_EQ" | "BSE_FNO" => Exchange::Bse,
        "NSE_FNO" => Exchange::Nfo,
        "NSE_CURRENCY" | "BSE_CURRENCY" => Exchange::Cds,
        "MCX_COMM" => Exchange::Mcx,
        _ => Exchange::Nse,
    }
}

fn dhan_product_type(p: Product) -> &'static str {
    match p {
        Product::Delivery => "CNC",
        Product::Intraday | Product::CoverOrder | Product::BracketOrder => "INTRADAY",
        Product::Normal => "MARGIN",
        Product::Mtf => "MTF",
    }
}

fn parse_dhan_product(s: &str) -> Product {
    match s.to_uppercase().as_str() {
        "INTRADAY" | "MIS" => Product::Intraday,
        "MARGIN" | "NRML" => Product::Normal,
        "MTF" => Product::Mtf,
        _ => Product::Delivery,
    }
}

fn dhan_order_type(ot: OrderType) -> &'static str {
    match ot {
        OrderType::Market => "MARKET",
        OrderType::Limit(_) => "LIMIT",
        OrderType::StopLimit { .. } => "STOP_LOSS",
        // SEBI MPP: SL-M maps to STOP_LOSS with limit protection
        OrderType::StopLoss(_) => "STOP_LOSS",
    }
}

fn parse_dhan_order_type(s: &str, price: Price, trigger: Price) -> OrderType {
    match s.to_uppercase().as_str() {
        "LIMIT" => OrderType::Limit(price),
        "STOP_LOSS" | "SL" => OrderType::StopLimit {
            trigger,
            limit: price,
        },
        "STOP_LOSS_MARKET" | "SL-M" => OrderType::StopLoss(trigger),
        _ => OrderType::Market,
    }
}

fn parse_dhan_status(s: &str) -> OrderStatus {
    match s.to_uppercase().as_str() {
        "TRANSIT" | "PENDING" => OrderStatus::PendingNew,
        "OPEN" => OrderStatus::New,
        "PART_TRADED" => OrderStatus::PartiallyFilled,
        "TRADED" => OrderStatus::Filled,
        "CANCELLED" => OrderStatus::Cancelled,
        "REJECTED" => OrderStatus::Rejected,
        "EXPIRED" => OrderStatus::Expired,
        _ => OrderStatus::PendingNew,
    }
}

/// Decoded DhanHQ v2 WebSocket order-update frame (`wss://api-order-update.dhan.co`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DhanWsOrderUpdate {
    /// Dhan order id.
    pub order_id: String,
    /// Exchange order id, if assigned.
    pub exchange_order_id: Option<String>,
    /// Correlation id.
    pub correlation_id: Option<String>,
    /// Normalized order status.
    pub status: OrderStatus,
    /// Filled quantity.
    pub filled_qty: Quantity,
    /// Average traded price.
    pub avg_traded_price: Price,
}

/// Parse a raw JSON frame from `wss://api-order-update.dhan.co`.
pub fn parse_dhan_ws_order_update(raw: &str) -> Result<DhanWsOrderUpdate, BrokerError> {
    let v: Value = serde_json::from_str(raw)
        .map_err(|e| BrokerError::Rejected(format!("invalid dhan ws frame: {e}")))?;
    let data = v.get("Data").unwrap_or(&v);
    let order_id = data
        .get("orderNo")
        .or_else(|| data.get("orderId"))
        .and_then(Value::as_str)
        .ok_or_else(|| BrokerError::Rejected("dhan ws frame missing orderNo".into()))?
        .to_string();
    let status = data
        .get("orderStatus")
        .and_then(Value::as_str)
        .map(parse_dhan_status)
        .unwrap_or(OrderStatus::PendingNew);
    let filled_dec = json_decimal(data.get("filledQty")).unwrap_or(Decimal::ZERO);
    let filled_qty = Quantity::try_new(filled_dec)
        .map_err(|e| BrokerError::Rejected(format!("invalid ws filledQty: {e}")))?;
    let avg_dec = json_decimal(data.get("avgTradedPrice")).unwrap_or(Decimal::ZERO);
    let avg_traded_price = Price::try_new(avg_dec)
        .map_err(|e| BrokerError::Rejected(format!("invalid ws avgTradedPrice: {e}")))?;
    Ok(DhanWsOrderUpdate {
        order_id,
        exchange_order_id: data
            .get("exchangeOrderNo")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        correlation_id: data
            .get("correlationId")
            .and_then(Value::as_str)
            .map(ToString::to_string),
        status,
        filled_qty,
        avg_traded_price,
    })
}

fn json_decimal(v: Option<&Value>) -> Option<Decimal> {
    let val = v?;
    match val {
        Value::String(s) => Decimal::from_str(s.trim()).ok(),
        Value::Number(n) => Decimal::from_str(&n.to_string()).ok(),
        _ => None,
    }
}

/// DhanHQ v2 execution adapter.
pub struct DhanExecutor {
    /// Dhan client ID.
    pub client_id: String,
    /// Base URL (configurable for testing).
    pub base_url: String,
    token_provider: Arc<dyn TokenProvider>,
    security_ids: HashMap<InstrumentId, String>,
    client: reqwest::Client,
    http1_client: reqwest::Client,
}

impl std::fmt::Debug for DhanExecutor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DhanExecutor")
            .field("client_id", &self.client_id)
            .field("base_url", &self.base_url)
            .field("access_token", &"[REDACTED]")
            .finish()
    }
}

impl DhanExecutor {
    /// Build a new DhanHQ v2 executor with a static access token.
    pub fn new(client_id: impl Into<String>, access_token: SecretString) -> Self {
        let provider = Arc::new(StaticTokenProvider::new(access_token.expose_secret()));
        Self::with_token_provider(client_id, provider)
    }

    /// Build with a custom [`TokenProvider`].
    pub fn with_token_provider(
        client_id: impl Into<String>,
        token_provider: Arc<dyn TokenProvider>,
    ) -> Self {
        let client = tantra_exec_auth::build_http_client(
            &tantra_core::EgressConfig::default(),
            std::time::Duration::from_secs(10),
        )
        .unwrap_or_else(|_| reqwest::Client::new());
        // Pin Forever Orders (/v2/forever/orders) to HTTP/1.1 to avoid AWS ELB HTTP/2 301 bug.
        let http1_client = tantra_exec_auth::build_http1_client(
            &tantra_core::EgressConfig::default(),
            std::time::Duration::from_secs(10),
        )
        .unwrap_or_else(|_| client.clone());
        Self {
            client_id: client_id.into(),
            base_url: DHAN_API_BASE_URL.to_string(),
            token_provider,
            security_ids: HashMap::new(),
            client,
            http1_client,
        }
    }

    /// Override base URL (for wire-mock tests).
    #[must_use]
    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into().trim_end_matches('/').to_string();
        self
    }

    /// Register Dhan `securityId` mapping for an [`InstrumentId`].
    #[must_use]
    pub fn with_security_id(
        mut self,
        instrument: InstrumentId,
        security_id: impl Into<String>,
    ) -> Self {
        self.security_ids.insert(instrument, security_id.into());
        self
    }

    /// Probe Dhan session health with 3-state [`SessionHealth`].
    pub async fn probe_session(&self) -> SessionHealth {
        match self.request_json(Method::GET, "/v2/fundlimit", None).await {
            Ok(_) => SessionHealth::Valid,
            Err(BrokerError::Auth(_)) => SessionHealth::Expired,
            Err(e) => SessionHealth::Inconclusive {
                reason: e.to_string(),
            },
        }
    }

    fn security_id_for(&self, instrument: &InstrumentId) -> String {
        self.security_ids
            .get(instrument)
            .cloned()
            .unwrap_or_else(|| instrument.symbol().to_string())
    }

    async fn auth_headers(&self) -> Result<HeaderMap, BrokerError> {
        let tokens = self
            .token_provider
            .current()
            .await
            .map_err(|e| BrokerError::Auth(e.to_string()))?;
        let mut headers = HeaderMap::new();
        headers.insert(
            "access-token",
            HeaderValue::from_str(tokens.access_token.expose_secret())
                .map_err(|e| BrokerError::Auth(format!("invalid access-token header: {e}")))?,
        );
        headers.insert(
            "client-id",
            HeaderValue::from_str(&self.client_id)
                .map_err(|e| BrokerError::Auth(format!("invalid client-id header: {e}")))?,
        );
        Ok(headers)
    }

    /// Renew the rolling 24-hour DhanHQ v2 access token via `GET /v2/RenewToken`.
    pub async fn renew_token(&self) -> Result<SecretString, BrokerError> {
        let val = self
            .request_json(Method::GET, "/v2/RenewToken", None)
            .await?;
        let token = val
            .get("accessToken")
            .or_else(|| val.get("token"))
            .and_then(Value::as_str)
            .ok_or_else(|| BrokerError::Auth("dhan RenewToken missing accessToken".into()))?;
        Ok(SecretString::new(token))
    }

    /// Bind static egress IP via `POST /v2/ip/setIP` (7-day lock per DhanHQ v2).
    pub async fn set_static_ip(&self, ip: &str, ip_flag: &str) -> Result<(), BrokerError> {
        let payload = json!({
            "dhanClientId": self.client_id,
            "ip": ip,
            "ipFlag": ip_flag,
        });
        self.request_json(Method::POST, "/v2/ip/setIP", Some(payload))
            .await?;
        Ok(())
    }

    /// Place a DhanHQ v2 Super Order (`POST /v2/super/orders`).
    pub async fn place_super_order(&self, spec: &SuperOrderSpec) -> Result<OrderAck, BrokerError> {
        let qty_u32 = quantity_to_u32_exact(spec.entry.quantity.value())?;
        let corr = encode_dhan_correlation_id(spec.entry.client_order_id.as_uuid());
        let payload = json!({
            "dhanClientId": self.client_id,
            "correlationId": corr,
            "transactionType": match spec.entry.side { OrderSide::Buy => "BUY", OrderSide::Sell => "SELL" },
            "exchangeSegment": dhan_exchange_segment(spec.entry.instrument.exchange()),
            "productType": dhan_product_type(spec.entry.product),
            "orderType": dhan_order_type(spec.entry.order_type),
            "securityId": self.security_id_for(&spec.entry.instrument),
            "quantity": qty_u32,
            "price": spec.entry.order_type.limit_price().map_or_else(|| "0".to_string(), |p| p.value().to_string()),
            "targetPrice": spec.target_price.value().to_string(),
            "stopLossPrice": spec.stop_loss_price.value().to_string(),
            "trailingJump": spec.trailing_jump.map_or_else(|| "0".to_string(), |p| p.value().to_string()),
        });
        let val = self
            .request_json(Method::POST, "/v2/super/orders", Some(payload))
            .await?;
        let order_id = val
            .get("orderId")
            .and_then(Value::as_str)
            .unwrap_or("pending")
            .to_string();
        let status = val
            .get("orderStatus")
            .and_then(Value::as_str)
            .map(parse_dhan_status)
            .unwrap_or(OrderStatus::PendingNew);
        Ok(OrderAck {
            order_id,
            client_order_id: spec.entry.client_order_id,
            exchange_order_id: None,
            status,
            timestamp: Utc::now(),
            correlation_id: spec.entry.correlation_id,
            client_id: spec.entry.client_id.clone(),
            trace_context: spec.entry.trace_context,
        })
    }

    /// Modify a leg of a DhanHQ v2 Super Order (`PUT /v2/super/orders/{id}`).
    pub async fn modify_super_leg(
        &self,
        id: &str,
        leg_name: &str,
        new_price: Price,
        new_qty: Option<Quantity>,
    ) -> Result<(), BrokerError> {
        let mut payload = serde_json::Map::new();
        payload.insert("dhanClientId".into(), json!(self.client_id));
        payload.insert("orderId".into(), json!(id));
        payload.insert("legName".into(), json!(leg_name));
        payload.insert("price".into(), json!(new_price.value().to_string()));
        if let Some(q) = new_qty {
            payload.insert("quantity".into(), json!(quantity_to_u32_exact(q.value())?));
        }
        let path = format!("/v2/super/orders/{id}");
        self.request_json(Method::PUT, &path, Some(Value::Object(payload)))
            .await?;
        Ok(())
    }

    /// Cancel a leg of a DhanHQ v2 Super Order (`DELETE /v2/super/orders/{id}/{leg_name}`).
    pub async fn cancel_super_leg(&self, id: &str, leg_name: &str) -> Result<(), BrokerError> {
        let path = format!("/v2/super/orders/{id}/{leg_name}");
        self.request_json(Method::DELETE, &path, None).await?;
        Ok(())
    }

    async fn request_json(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, BrokerError> {
        let client = if path.starts_with("/v2/forever") {
            &self.http1_client
        } else {
            &self.client
        };
        let url = format!("{}{}", self.base_url, path);
        let headers = self.auth_headers().await?;
        let mut req = client.request(method, &url).headers(headers);
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = req.send().await.map_err(|e| {
            if e.is_timeout() {
                BrokerError::Timeout
            } else {
                BrokerError::Transport(e.to_string())
            }
        })?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| BrokerError::Transport(e.to_string()))?;

        // Check DH-904 / DH-805 BEFORE 401: Dhan sends rate-limit errors on HTTP 401.
        if status.as_u16() == 429 || text.contains("DH-904") || text.contains("DH-805") {
            return Err(BrokerError::RateLimited(format!(
                "dhan rate limit ({status}): {text}"
            )));
        }
        if status.as_u16() == 401 {
            return Err(BrokerError::Auth(format!("dhan 401 unauthorized: {text}")));
        }
        if !status.is_success() {
            return Err(BrokerError::Rejected(format!("dhan HTTP {status}: {text}")));
        }
        if text.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&text)
            .map_err(|e| BrokerError::Rejected(format!("invalid dhan json: {e}")))
    }
}

#[async_trait]
impl BrokerExecutor for DhanExecutor {
    fn name(&self) -> &str {
        "dhan"
    }

    async fn health_check(&self) -> Result<BrokerHealth, BrokerError> {
        let started = Instant::now();
        let res = self.request_json(Method::GET, "/v2/fundlimit", None).await;
        let latency = Some(Decimal::from(started.elapsed().as_millis() as u64));
        match res {
            Ok(_) => Ok(BrokerHealth {
                broker: "dhan".into(),
                session_valid: true,
                authenticated_user: Some(self.client_id.clone()),
                latency,
                detail: "ok".into(),
            }),
            Err(BrokerError::Auth(msg)) => Ok(BrokerHealth {
                broker: "dhan".into(),
                session_valid: false,
                authenticated_user: Some(self.client_id.clone()),
                latency,
                detail: msg,
            }),
            Err(e) => Ok(BrokerHealth {
                broker: "dhan".into(),
                session_valid: false,
                authenticated_user: Some(self.client_id.clone()),
                latency,
                detail: e.to_string(),
            }),
        }
    }

    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        let qty_u32 = quantity_to_u32_exact(req.quantity.value())?;
        let corr = encode_dhan_correlation_id(req.client_order_id.as_uuid());
        let path = match req.variety {
            OrderVariety::SuperBracket => "/v2/super/orders",
            OrderVariety::ForeverGtt => "/v2/forever/orders",
            _ => "/v2/orders",
        };
        let payload = json!({
            "dhanClientId": self.client_id,
            "correlationId": corr,
            "transactionType": match req.side { OrderSide::Buy => "BUY", OrderSide::Sell => "SELL" },
            "exchangeSegment": dhan_exchange_segment(req.instrument.exchange()),
            "productType": dhan_product_type(req.product),
            "orderType": dhan_order_type(req.order_type),
            "validity": "DAY",
            "securityId": self.security_id_for(&req.instrument),
            "quantity": qty_u32,
            "price": req.order_type.limit_price().map_or_else(|| "0".to_string(), |p| p.value().to_string()),
            "triggerPrice": req.order_type.trigger_price().map_or_else(|| "0".to_string(), |p| p.value().to_string()),
        });
        let val = self.request_json(Method::POST, path, Some(payload)).await?;
        let order_id = val
            .get("orderId")
            .and_then(Value::as_str)
            .ok_or_else(|| BrokerError::OutcomeUnknown {
                client_order_id: req.client_order_id.as_uuid(),
                message: "dhan order response missing orderId".into(),
            })?
            .to_string();
        let status = val
            .get("orderStatus")
            .and_then(Value::as_str)
            .map(parse_dhan_status)
            .unwrap_or(OrderStatus::PendingNew);
        Ok(OrderAck {
            order_id,
            client_order_id: req.client_order_id,
            exchange_order_id: None,
            status,
            timestamp: Utc::now(),
            correlation_id: req.correlation_id,
            client_id: req.client_id,
            trace_context: req.trace_context,
        })
    }

    async fn get_order_status(&self, order_id: &str) -> Result<OrderStatus, BrokerError> {
        let book = self.fetch_order_book().await?;
        book.into_iter()
            .find(|s| s.order_id == order_id)
            .map(|s| s.status)
            .ok_or_else(|| BrokerError::OrderNotFound(order_id.to_string()))
    }

    async fn cancel_order(&self, req: &CancelRequest) -> Result<(), BrokerError> {
        let oid = resolve_venue_order_id(self, req.order_id.as_ref(), req.client_order_id).await?;
        let path = format!("/v2/orders/{oid}");
        self.request_json(Method::DELETE, &path, None).await?;
        Ok(())
    }

    async fn modify_order(&self, req: &ModifyRequest) -> Result<OrderAck, BrokerError> {
        let oid = resolve_venue_order_id(self, req.order_id.as_ref(), req.client_order_id).await?;
        let path = format!("/v2/orders/{oid}");
        let mut payload = serde_json::Map::new();
        payload.insert("dhanClientId".into(), json!(self.client_id));
        payload.insert("orderId".into(), json!(oid));
        if let Some(q) = req.new_qty {
            let qty_u32 = quantity_to_u32_exact(q.value())?;
            payload.insert("quantity".into(), json!(qty_u32));
        }
        if let Some(p) = req.new_price {
            payload.insert("price".into(), json!(p.value().to_string()));
        }
        if let Some(tp) = req.new_trigger_price {
            payload.insert("triggerPrice".into(), json!(tp.value().to_string()));
        }
        if let Some(ot) = req.new_order_type {
            payload.insert("orderType".into(), json!(dhan_order_type(ot)));
        }
        let val = self
            .request_json(Method::PUT, &path, Some(Value::Object(payload)))
            .await?;
        let status = val
            .get("orderStatus")
            .and_then(Value::as_str)
            .map(parse_dhan_status)
            .unwrap_or(OrderStatus::PendingNew);
        Ok(OrderAck {
            order_id: oid,
            client_order_id: req
                .client_order_id
                .unwrap_or_else(|| ClientOrderId::new(Uuid::new_v4())),
            exchange_order_id: None,
            status,
            timestamp: Utc::now(),
            correlation_id: None,
            client_id: None,
            trace_context: None,
        })
    }

    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        let val = self.request_json(Method::GET, "/v2/orders", None).await?;
        let arr = val.as_array().cloned().unwrap_or_default();
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let sym = item
                .get("tradingSymbol")
                .and_then(Value::as_str)
                .unwrap_or("UNKNOWN");
            let exch = item
                .get("exchangeSegment")
                .and_then(Value::as_str)
                .map(parse_dhan_exchange)
                .unwrap_or(Exchange::Nse);
            let Ok(instrument) = InstrumentId::try_new(exch, sym) else {
                continue;
            };
            let order_id = item
                .get("orderId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let side = match item.get("transactionType").and_then(Value::as_str) {
                Some("SELL") => OrderSide::Sell,
                _ => OrderSide::Buy,
            };
            let price = json_decimal(item.get("price")).and_then(|d| Price::try_new(d).ok());
            let trigger_price =
                json_decimal(item.get("triggerPrice")).and_then(|d| Price::try_new(d).ok());
            let order_type = item
                .get("orderType")
                .and_then(Value::as_str)
                .map(|s| {
                    parse_dhan_order_type(
                        s,
                        price.unwrap_or(Price::ZERO),
                        trigger_price.unwrap_or(Price::ZERO),
                    )
                })
                .unwrap_or(OrderType::Market);
            let quantity =
                Quantity::try_new(json_decimal(item.get("quantity")).unwrap_or(Decimal::ZERO))
                    .unwrap_or(Quantity::ZERO);
            let filled_quantity =
                Quantity::try_new(json_decimal(item.get("filledQty")).unwrap_or(Decimal::ZERO))
                    .unwrap_or(Quantity::ZERO);
            let status = item
                .get("orderStatus")
                .and_then(Value::as_str)
                .map(parse_dhan_status)
                .unwrap_or(OrderStatus::PendingNew);
            out.push(OrderSnapshot {
                order_id,
                client_order_id: None,
                exchange_order_id: item
                    .get("exchangeOrderId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string),
                tag: item
                    .get("correlationId")
                    .and_then(Value::as_str)
                    .map(ToString::to_string),
                instrument,
                side,
                order_type,
                quantity,
                filled_quantity,
                price,
                trigger_price,
                average_price: json_decimal(item.get("avgTradedPrice"))
                    .and_then(|d| Price::try_new(d).ok()),
                status,
                timestamp: Utc::now(),
                product: Some(
                    item.get("productType")
                        .and_then(Value::as_str)
                        .map(parse_dhan_product)
                        .unwrap_or(Product::Delivery),
                ),
            });
        }
        Ok(out)
    }

    async fn fetch_holdings(&self) -> Result<Vec<BrokerHolding>, BrokerError> {
        let val = self.request_json(Method::GET, "/v2/holdings", None).await?;
        let arr = val.as_array().cloned().unwrap_or_default();
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let sym = item
                .get("tradingSymbol")
                .and_then(Value::as_str)
                .unwrap_or("UNKNOWN");
            let exch = item
                .get("exchange")
                .and_then(Value::as_str)
                .map(parse_dhan_exchange)
                .unwrap_or(Exchange::Nse);
            let Ok(instrument) = InstrumentId::try_new(exch, sym) else {
                continue;
            };
            let qty_dec = json_decimal(item.get("availableQty"))
                .or_else(|| json_decimal(item.get("totalQty")))
                .unwrap_or(Decimal::ZERO);
            let t1_dec = json_decimal(item.get("t1Qty")).unwrap_or(Decimal::ZERO);
            let avg_dec = json_decimal(item.get("avgCostPrice")).unwrap_or(Decimal::ZERO);
            let ltp_dec = json_decimal(item.get("lastTradedPrice"));
            let coll_dec = json_decimal(item.get("collateralQty"));
            out.push(BrokerHolding {
                instrument,
                isin: item
                    .get("isin")
                    .and_then(Value::as_str)
                    .map(ToString::to_string),
                quantity: Quantity::try_new(qty_dec).unwrap_or(Quantity::ZERO),
                t1_quantity: Quantity::try_new(t1_dec).unwrap_or(Quantity::ZERO),
                average_price: Price::try_new(avg_dec).unwrap_or(Price::ZERO),
                last_price: ltp_dec.and_then(|d| Price::try_new(d).ok()),
                collateral_quantity: coll_dec.and_then(|d| Quantity::try_new(d).ok()),
            });
        }
        Ok(out)
    }

    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        let val = self
            .request_json(Method::GET, "/v2/positions", None)
            .await?;
        let arr = val.as_array().cloned().unwrap_or_default();
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let sym = item
                .get("tradingSymbol")
                .and_then(Value::as_str)
                .unwrap_or("UNKNOWN");
            let exch = item
                .get("exchangeSegment")
                .and_then(Value::as_str)
                .map(parse_dhan_exchange)
                .unwrap_or(Exchange::Nse);
            let Ok(instrument) = InstrumentId::try_new(exch, sym) else {
                continue;
            };
            let net_qty = json_decimal(item.get("netQty")).unwrap_or(Decimal::ZERO);
            let side = if net_qty < Decimal::ZERO {
                PositionSide::Short
            } else {
                PositionSide::Long
            };
            let abs_qty = Quantity::try_new(net_qty.abs()).unwrap_or(Quantity::ZERO);
            let avg_dec = json_decimal(item.get("buyAvg"))
                .or_else(|| json_decimal(item.get("costPrice")))
                .unwrap_or(Decimal::ZERO);
            out.push(BrokerPosition {
                instrument,
                product: item
                    .get("productType")
                    .and_then(Value::as_str)
                    .map(parse_dhan_product)
                    .unwrap_or(Product::Intraday),
                side,
                quantity: abs_qty,
                average_price: Price::try_new(avg_dec).unwrap_or(Price::ZERO),
                realized_pnl: json_decimal(item.get("realizedProfit")).map(Money::inr),
                last_price: None,
            });
        }
        Ok(out)
    }

    async fn fetch_margins(&self) -> Result<BrokerMargins, BrokerError> {
        let val = self
            .request_json(Method::GET, "/v2/fundlimit", None)
            .await?;
        // DhanHQ v2 documented typo: "availabelBalance"
        let avail = json_decimal(val.get("availabelBalance"))
            .or_else(|| json_decimal(val.get("availableBalance")))
            .unwrap_or(Decimal::ZERO);
        let used = json_decimal(val.get("utilizedAmount")).unwrap_or(Decimal::ZERO);
        let collateral = json_decimal(val.get("collateralAmount")).unwrap_or(Decimal::ZERO);
        Ok(BrokerMargins {
            available_cash: Money::inr(avail.max(Decimal::ZERO)),
            used_margin: Money::inr(used.max(Decimal::ZERO)),
            collateral: Money::inr(collateral.max(Decimal::ZERO)),
        })
    }

    async fn estimate_basket_margin(
        &self,
        orders: &[OrderRequest],
    ) -> Result<BasketMarginEstimate, BrokerError> {
        let scripts: Vec<Value> = orders
            .iter()
            .map(|r| {
                json!({
                    "exchangeSegment": dhan_exchange_segment(r.instrument.exchange()),
                    "transactionType": match r.side { OrderSide::Buy => "BUY", OrderSide::Sell => "SELL" },
                    "quantity": r.quantity.value().to_string(),
                    "productType": dhan_product_type(r.product),
                    "securityId": self.security_id_for(&r.instrument),
                    "price": r.order_type.limit_price().map_or_else(|| "0".to_string(), |p| p.value().to_string()),
                    "triggerPrice": r.order_type.trigger_price().map_or_else(|| "0".to_string(), |p| p.value().to_string()),
                })
            })
            .collect();
        let payload = json!({
            "dhanClientId": self.client_id,
            "includePosition": true,
            "scripts": scripts,
        });
        let val = self
            .request_json(Method::POST, "/v2/margincalculator/multi", Some(payload))
            .await?;
        let total = json_decimal(val.get("totalMargin")).unwrap_or(Decimal::ZERO);
        let hedge_benefit = json_decimal(val.get("hedgeBenefit")).unwrap_or(Decimal::ZERO);
        let initial = (total + hedge_benefit).max(Decimal::ZERO);
        let final_m = total.max(Decimal::ZERO);
        BasketMarginEstimate::try_new(Money::inr(initial), Money::inr(final_m), Vec::new())
    }

    async fn fetch_day_trades(&self) -> Result<Vec<BrokerTrade>, BrokerError> {
        let val = self.request_json(Method::GET, "/v2/trades", None).await?;
        let arr = val.as_array().cloned().unwrap_or_default();
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let trade_id = item
                .get("exchangeTradeId")
                .or_else(|| item.get("dhanClientId"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let order_id = item
                .get("orderId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let price =
                Price::try_new(json_decimal(item.get("tradedPrice")).unwrap_or(Decimal::ZERO))
                    .unwrap_or(Price::ZERO);
            let quantity = Quantity::try_new(
                json_decimal(item.get("tradedQuantity")).unwrap_or(Decimal::ZERO),
            )
            .unwrap_or(Quantity::ZERO);
            let timestamp = item
                .get("exchangeTime")
                .and_then(Value::as_str)
                .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
                .map_or_else(Utc::now, |dt| dt.with_timezone(&Utc));
            out.push(BrokerTrade {
                trade_id,
                order_id,
                price,
                quantity,
                timestamp,
                fee: None,
                fee_breakdown: None,
            });
        }
        Ok(out)
    }

    async fn convert_position(&self, req: &PositionConvertRequest) -> Result<(), BrokerError> {
        let payload = json!({
            "dhanClientId": self.client_id,
            "fromProductType": dhan_product_type(req.from),
            "exchangeSegment": dhan_exchange_segment(req.instrument.exchange()),
            "positionType": "LONG",
            "securityId": self.security_id_for(&req.instrument),
            "convertQty": req.quantity.value().to_string(),
            "toProductType": dhan_product_type(req.to),
        });
        self.request_json(Method::POST, "/v2/positions/convert", Some(payload))
            .await?;
        Ok(())
    }

    async fn set_broker_kill_switch(&self, engaged: bool) -> Result<(), BrokerError> {
        let status = if engaged { "ACTIVATE" } else { "DEACTIVATE" };
        let path = format!("/v2/killswitch?killSwitchStatus={status}");
        self.request_json(Method::POST, &path, None).await?;
        Ok(())
    }

    async fn cancel_all_orders(&self) -> Result<Vec<String>, BrokerError> {
        let book = self.fetch_order_book().await?;
        let mut cancelled = Vec::new();
        for row in book {
            if !row.status.is_terminal() {
                let path = format!("/v2/orders/{}", row.order_id);
                if self.request_json(Method::DELETE, &path, None).await.is_ok() {
                    cancelled.push(row.order_id);
                }
            }
        }
        Ok(cancelled)
    }

    async fn estimate_order_margin(
        &self,
        req: &OrderRequest,
    ) -> Result<MarginBreakdown, BrokerError> {
        let qty_u32 = quantity_to_u32_exact(req.quantity.value())?;
        let payload = json!({
            "dhanClientId": self.client_id,
            "exchangeSegment": dhan_exchange_segment(req.instrument.exchange()),
            "transactionType": match req.side { OrderSide::Buy => "BUY", OrderSide::Sell => "SELL" },
            "quantity": qty_u32,
            "productType": dhan_product_type(req.product),
            "securityId": self.security_id_for(&req.instrument),
            "price": req.order_type.limit_price().map_or_else(|| "0".to_string(), |p| p.value().to_string()),
            "triggerPrice": req.order_type.trigger_price().map_or_else(|| "0".to_string(), |p| p.value().to_string()),
        });
        let val = self
            .request_json(Method::POST, "/v2/margincalculator", Some(payload))
            .await?;
        let total = json_decimal(val.get("totalMargin")).unwrap_or(Decimal::ZERO);
        let span = json_decimal(val.get("spanMargin")).unwrap_or(Decimal::ZERO);
        let exposure = json_decimal(val.get("exposureMargin")).unwrap_or(Decimal::ZERO);
        let hedge_benefit = json_decimal(val.get("hedgeBenefit")).unwrap_or(Decimal::ZERO);
        Ok(MarginBreakdown {
            initial: Money::inr(total.max(Decimal::ZERO)),
            span: Money::inr(span.max(Decimal::ZERO)),
            exposure: Money::inr(exposure.max(Decimal::ZERO)),
            option_premium: Money::inr(Decimal::ZERO),
            hedge_benefit: Money::inr(hedge_benefit.max(Decimal::ZERO)),
            final_required: Money::inr((total - hedge_benefit).max(Decimal::ZERO)),
        })
    }

    async fn place_gtt(&self, spec: &GttOrderSpec) -> Result<GttOrder, BrokerError> {
        let leg = spec.legs.first().ok_or_else(|| {
            BrokerError::InvalidRequest("GTT order requires at least one leg".into())
        })?;
        let qty_u32 = quantity_to_u32_exact(leg.quantity.value())?;
        let order_flag = match spec.kind {
            GttTriggerKind::Single => "SINGLE",
            GttTriggerKind::Oco => "OCO",
        };
        let payload = json!({
            "dhanClientId": self.client_id,
            "orderFlag": order_flag,
            "transactionType": match leg.side { OrderSide::Buy => "BUY", OrderSide::Sell => "SELL" },
            "exchangeSegment": dhan_exchange_segment(spec.instrument.exchange()),
            "productType": dhan_product_type(spec.product),
            "orderType": dhan_order_type(leg.order_type),
            "validity": "DAY",
            "securityId": self.security_id_for(&spec.instrument),
            "quantity": qty_u32,
            "price": leg.order_type.limit_price().map_or_else(|| "0".to_string(), |p| p.value().to_string()),
            "triggerPrice": leg.trigger_price.value().to_string(),
        });
        let val = self
            .request_json(Method::POST, "/v2/forever/orders", Some(payload))
            .await?;
        let id = val
            .get("orderId")
            .and_then(Value::as_str)
            .unwrap_or("pending");
        Ok(GttOrder {
            id: VenueOrderId::new(if id.is_empty() { "pending" } else { id }),
            spec: spec.clone(),
            status: GttStatus::Active,
        })
    }

    async fn modify_gtt(&self, id: &str, spec: &GttOrderSpec) -> Result<GttOrder, BrokerError> {
        let leg = spec.legs.first().ok_or_else(|| {
            BrokerError::InvalidRequest("GTT modify requires at least one leg".into())
        })?;
        let qty_u32 = quantity_to_u32_exact(leg.quantity.value())?;
        let order_flag = match spec.kind {
            GttTriggerKind::Single => "SINGLE",
            GttTriggerKind::Oco => "OCO",
        };
        let payload = json!({
            "dhanClientId": self.client_id,
            "orderId": id,
            "orderFlag": order_flag,
            "legName": "TARGET_LEG",
            "quantity": qty_u32,
            "price": leg.order_type.limit_price().map_or_else(|| "0".to_string(), |p| p.value().to_string()),
            "triggerPrice": leg.trigger_price.value().to_string(),
            "validity": "DAY",
        });
        let path = format!("/v2/forever/orders/{id}");
        self.request_json(Method::PUT, &path, Some(payload)).await?;
        Ok(GttOrder {
            id: VenueOrderId::new(id),
            spec: spec.clone(),
            status: GttStatus::Active,
        })
    }

    async fn cancel_gtt(&self, id: &str) -> Result<(), BrokerError> {
        let path = format!("/v2/forever/orders/{id}");
        self.request_json(Method::DELETE, &path, None).await?;
        Ok(())
    }

    async fn fetch_gtts(&self) -> Result<Vec<GttOrder>, BrokerError> {
        let val = self
            .request_json(Method::GET, "/v2/forever/orders", None)
            .await?;
        let arr = val.as_array().cloned().unwrap_or_default();
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let id = item
                .get("orderId")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let sym = item
                .get("tradingSymbol")
                .and_then(Value::as_str)
                .unwrap_or("UNKNOWN");
            let ex = parse_dhan_exchange(
                item.get("exchangeSegment")
                    .and_then(Value::as_str)
                    .unwrap_or("NSE_EQ"),
            );
            let Ok(instrument) = InstrumentId::try_new(ex, sym) else {
                continue;
            };
            let trigger_price =
                Price::try_new(json_decimal(item.get("triggerPrice")).unwrap_or(Decimal::ONE))
                    .unwrap_or(Price::ZERO);
            let limit_price =
                Price::try_new(json_decimal(item.get("price")).unwrap_or(Decimal::ONE))
                    .unwrap_or(Price::ZERO);
            let quantity =
                Quantity::try_new(json_decimal(item.get("quantity")).unwrap_or(Decimal::ONE))
                    .unwrap_or(Quantity::ZERO);
            let side = match item.get("transactionType").and_then(Value::as_str) {
                Some("SELL") => OrderSide::Sell,
                _ => OrderSide::Buy,
            };
            let kind = match item.get("orderFlag").and_then(Value::as_str) {
                Some("OCO") => GttTriggerKind::Oco,
                _ => GttTriggerKind::Single,
            };
            let product = parse_dhan_product(
                item.get("productType")
                    .and_then(Value::as_str)
                    .unwrap_or("CNC"),
            );
            out.push(GttOrder {
                id: VenueOrderId::new(id),
                spec: GttOrderSpec {
                    instrument,
                    kind,
                    legs: vec![tantra_core::GttLeg {
                        side,
                        quantity,
                        trigger_price,
                        order_type: OrderType::Limit(limit_price),
                    }],
                    product,
                    algo_id: tantra_core::AlgoId::new("dhan-gtt"),
                    client_id: None,
                },
                status: GttStatus::Active,
            });
        }
        Ok(out)
    }
}
