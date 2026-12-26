//! Upstox v2 wire-token → canonical-enum mapping tables.
//!
//! Table-driven replacement for the ad-hoc match chains that previously
//! translated Upstox's order status, side, order-type and exchange-segment
//! tokens inside `lib.rs`/`ws.rs`. Every Upstox wire token an adapter can
//! meet is declared here once, as data, and the REST and WebSocket feed paths
//! both look the same tables up through the small functions below.
//!
//! Lookups are ASCII case-insensitive — Upstox emits both `COMPLETE` and
//! `complete` in the wild.

use serde_json::Value;
use tantra_core::{Exchange, OrderSide, OrderStatus, OrderType, Price, Product, TimeInForce};
use tantra_exec_core::wiring::{BrokerEnumMap, OrderTypeKind};
use tantra_exec_core::{BrokerError, wire};

/// Upstox v2 order-status tokens → canonical [`OrderStatus`].
///
/// Both the REST order book (`complete`, `rejected`, `cancelled`, `open`) and
/// the portfolio WebSocket feed (`new`, `trigger pending`, `put order req
/// received`) share this vocabulary; unmapped/transitional statuses fall back
/// to [`OrderStatus::PendingNew`].
pub const UPSTOX_ORDER_STATUS: BrokerEnumMap<OrderStatus> = BrokerEnumMap::new(&[
    ("COMPLETE", OrderStatus::Filled),
    ("FILLED", OrderStatus::Filled),
    ("REJECTED", OrderStatus::Rejected),
    ("CANCELLED", OrderStatus::Cancelled),
    ("OPEN", OrderStatus::New),
    ("NEW", OrderStatus::New),
    ("TRIGGER PENDING", OrderStatus::PendingNew),
    ("PUT ORDER REQ RECEIVED", OrderStatus::PendingNew),
]);

/// Translate an Upstox order-status token into the canonical status.
pub fn order_status(status: &str) -> OrderStatus {
    UPSTOX_ORDER_STATUS
        .get(status)
        .unwrap_or(OrderStatus::PendingNew)
}

/// Strict inbound order-status translation (rejects unknown tokens).
pub fn try_order_status(status: &str) -> Result<OrderStatus, BrokerError> {
    UPSTOX_ORDER_STATUS.get(status).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported upstox order status: {status}"))
    })
}

/// Upstox order-side (`transaction_type`) tokens → canonical [`OrderSide`].
pub const UPSTOX_ORDER_SIDE: BrokerEnumMap<OrderSide> =
    BrokerEnumMap::new(&[("BUY", OrderSide::Buy), ("SELL", OrderSide::Sell)]);

/// Translate an Upstox `transaction_type` token into the canonical side.
///
/// Unmapped tokens default to [`OrderSide::Buy`], matching the previous
/// match-chain behavior.
pub fn order_side(transaction_type: &str) -> OrderSide {
    UPSTOX_ORDER_SIDE
        .get(transaction_type)
        .unwrap_or(OrderSide::Buy)
}

/// Strict inbound order-side translation (rejects unknown tokens).
pub fn try_order_side(transaction_type: &str) -> Result<OrderSide, BrokerError> {
    UPSTOX_ORDER_SIDE.get(transaction_type).ok_or_else(|| {
        BrokerError::InvalidRequest(format!(
            "unsupported upstox transaction_type: {transaction_type}"
        ))
    })
}

/// Outbound canonical [`OrderSide`] → Upstox `transaction_type` wire token.
pub fn outbound_side(side: OrderSide) -> &'static str {
    UPSTOX_ORDER_SIDE.wire_for(side).unwrap_or("BUY")
}

/// Upstox exchange-segment tokens → canonical [`Exchange`].
///
/// Upstox reports exchanges as instrument-token segments (`NSE_EQ`,
/// `MCX_FO`, `BSE_EQ`, …) as well as bare codes; every documented segment is
/// enumerated here and unknown segments fall back to [`Exchange::Nse`].
pub const UPSTOX_EXCHANGE: BrokerEnumMap<Exchange> = BrokerEnumMap::new(&[
    ("NSE_EQ", Exchange::Nse),
    ("NSE", Exchange::Nse),
    ("NSE_FO", Exchange::Nfo),
    ("NSE_CDS", Exchange::Cds),
    ("BSE_EQ", Exchange::Bse),
    ("BSE", Exchange::Bse),
    ("BSE_FO", Exchange::Bse),
    ("MCX_FO", Exchange::Mcx),
    ("MCX", Exchange::Mcx),
    ("MCX_EQ", Exchange::Mcx),
]);

/// Translate an Upstox exchange-segment token into the canonical exchange
/// (default NSE).
pub fn exchange(exchange: &str) -> Exchange {
    UPSTOX_EXCHANGE.get(exchange).unwrap_or(Exchange::Nse)
}

/// Strict inbound exchange-segment translation (rejects unsupported segments such as `BFO`).
pub fn try_exchange(exchange: &str) -> Result<Exchange, BrokerError> {
    UPSTOX_EXCHANGE.get(exchange).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported upstox exchange: {exchange}"))
    })
}

/// Outbound canonical [`Exchange`] → Upstox exchange-segment wire token.
pub fn outbound_exchange(exchange: Exchange) -> Result<&'static str, BrokerError> {
    UPSTOX_EXCHANGE.wire_for(exchange).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported upstox exchange: {exchange:?}"))
    })
}

/// Upstox order-type tokens → order-type *shape*.
///
/// Upstox's limit/trigger prices ride on the wire record next to the token, so
/// the table maps to an [`OrderTypeKind`] discriminant and [`order_type`]
/// applies the decoded prices.
pub const UPSTOX_ORDER_TYPE: BrokerEnumMap<OrderTypeKind> = BrokerEnumMap::new(&[
    ("MARKET", OrderTypeKind::Market),
    ("LIMIT", OrderTypeKind::Limit),
    ("SL-M", OrderTypeKind::StopLoss),
    ("SL", OrderTypeKind::StopLimit),
]);

/// Translate the Upstox order-type token + price/trigger trio into [`OrderType`].
///
/// Unmapped order types (AMO scheduling legs, exotic varieties) default to
/// [`OrderType::Market`], matching the previous match-chain behavior.
pub fn order_type(
    order_type: &str,
    price: Option<Value>,
    trigger: Option<Value>,
) -> Result<OrderType, BrokerError> {
    let kind = UPSTOX_ORDER_TYPE
        .get(order_type)
        .unwrap_or(OrderTypeKind::Market);
    decode_order_type_with_kind(order_type, kind, price, trigger)
}

/// Strict inbound order-type translation (rejects unsupported tokens).
pub fn try_order_type(
    order_type: &str,
    price: Option<Value>,
    trigger: Option<Value>,
) -> Result<OrderType, BrokerError> {
    let kind = UPSTOX_ORDER_TYPE.get(order_type).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported upstox order_type: {order_type}"))
    })?;
    decode_order_type_with_kind(order_type, kind, price, trigger)
}

fn decode_order_type_with_kind(
    order_type: &str,
    kind: OrderTypeKind,
    price: Option<Value>,
    trigger: Option<Value>,
) -> Result<OrderType, BrokerError> {
    let price = price.and_then(|v| wire::price_from_json(&v));
    let trigger = trigger.and_then(|v| wire::price_from_json(&v));
    let missing = |field: &str| {
        BrokerError::Transport(format!(
            "upstox order payload missing {field} for {order_type}"
        ))
    };
    let (price, trigger) = match kind {
        // Genuine wire zeros for MARKET are irrelevant to the order shape.
        OrderTypeKind::Market => (Price::ZERO, Price::ZERO),
        OrderTypeKind::Limit => (price.ok_or_else(|| missing("price"))?, Price::ZERO),
        OrderTypeKind::StopLoss => (
            Price::ZERO,
            trigger.ok_or_else(|| missing("trigger_price"))?,
        ),
        OrderTypeKind::StopLimit => (
            price.ok_or_else(|| missing("price"))?,
            trigger.ok_or_else(|| missing("trigger_price"))?,
        ),
    };
    Ok(kind.into_order_type(price, trigger))
}

/// Outbound [`OrderTypeKind`] → Upstox `order_type` wire token.
pub fn outbound_order_type(kind: OrderTypeKind) -> &'static str {
    UPSTOX_ORDER_TYPE.wire_for(kind).unwrap_or("MARKET")
}

/// Upstox v2 product tokens → canonical [`Product`].
pub const UPSTOX_PRODUCT: BrokerEnumMap<Product> = BrokerEnumMap::new(&[
    ("D", Product::Delivery),
    ("I", Product::Intraday),
    ("M", Product::Normal),
    ("MTF", Product::Mtf),
]);

/// Strict inbound product translation (rejects unknown/unsupported tokens).
pub fn try_product(product: &str) -> Result<Product, BrokerError> {
    UPSTOX_PRODUCT
        .get(product)
        .ok_or_else(|| BrokerError::Rejected(format!("unsupported upstox product: {product}")))
}

/// Outbound canonical [`Product`] → Upstox `product` wire token.
pub fn outbound_product(product: Product) -> Result<&'static str, BrokerError> {
    UPSTOX_PRODUCT.wire_for(product).ok_or_else(|| {
        BrokerError::Rejected(format!("product {product:?} has no upstox product code"))
    })
}

/// Upstox v2 validity (time-in-force) tokens → canonical [`TimeInForce`].
pub const UPSTOX_TIF: BrokerEnumMap<TimeInForce> =
    BrokerEnumMap::new(&[("DAY", TimeInForce::Day), ("IOC", TimeInForce::Ioc)]);

/// Strict inbound validity translation (rejects unsupported tokens such as `GTD`).
pub fn try_tif(validity: &str) -> Result<TimeInForce, BrokerError> {
    UPSTOX_TIF.get(validity).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported upstox validity: {validity}"))
    })
}

/// Outbound canonical [`TimeInForce`] → Upstox `validity` wire token.
pub fn outbound_tif(tif: TimeInForce) -> Result<&'static str, BrokerError> {
    UPSTOX_TIF.wire_for(tif).ok_or_else(|| {
        BrokerError::InvalidRequest(
            "TimeInForce::Gtc is not supported by Upstox v2 regular orders; use Day or Ioc".into(),
        )
    })
}
