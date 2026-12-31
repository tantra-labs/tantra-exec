//! Angel One SmartAPI wire-token → canonical-enum mapping tables.
//!
//! Table-driven replacement for ad-hoc match chains: every SmartAPI token an
//! adapter can meet (REST order book, REST positions and the SmartStream order
//! feed) is declared once here, as data, and both the REST and WebSocket paths
//! look the tables up through the small functions below.
//!
//! Lookups are ASCII case-insensitive — Angel One emits both `COMPLETE` and
//! `complete` in the wild.

use serde_json::Value;
use tantra_core::{Exchange, OrderSide, OrderStatus, OrderType, Price, Product, TimeInForce};
use tantra_exec_core::wiring::{BrokerEnumMap, OrderTypeKind};
use tantra_exec_core::{BrokerError, wire};

/// Angel One order-status tokens → canonical [`OrderStatus`].
///
/// The REST order book (`pending`, `open`, `trigger pending`, `complete`,
/// `cancelled`, `rejected`) and the SmartStream feed share the same
/// vocabulary; unmapped/transitional statuses fall back to
/// [`OrderStatus::PendingNew`].
pub const ANGEL_ORDER_STATUS: BrokerEnumMap<OrderStatus> = BrokerEnumMap::new(&[
    ("COMPLETE", OrderStatus::Filled),
    ("FILLED", OrderStatus::Filled),
    ("OPEN", OrderStatus::New),
    ("NEW", OrderStatus::New),
    ("PENDING", OrderStatus::PendingNew),
    ("TRIGGER PENDING", OrderStatus::PendingNew),
    ("PUT ORDER REQ RECEIVED", OrderStatus::PendingNew),
    ("CANCELLED", OrderStatus::Cancelled),
    ("CANCELED", OrderStatus::Cancelled),
    ("REJECTED", OrderStatus::Rejected),
]);

/// Translate an Angel One order-status token into the canonical status.
pub fn order_status(status: &str) -> OrderStatus {
    ANGEL_ORDER_STATUS
        .get(status)
        .unwrap_or(OrderStatus::PendingNew)
}

/// Strict inbound order-status translation (rejects unknown tokens).
pub fn try_order_status(status: &str) -> Result<OrderStatus, BrokerError> {
    ANGEL_ORDER_STATUS.get(status).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported angelone order status: {status}"))
    })
}

/// Angel One `transactiontype` tokens → canonical [`OrderSide`].
pub const ANGEL_ORDER_SIDE: BrokerEnumMap<OrderSide> =
    BrokerEnumMap::new(&[("BUY", OrderSide::Buy), ("SELL", OrderSide::Sell)]);

/// Translate an Angel One `transactiontype` token into the canonical side.
///
/// Unmapped tokens default to [`OrderSide::Buy`], matching the previous
/// match-chain behavior.
pub fn order_side(transaction_type: &str) -> OrderSide {
    ANGEL_ORDER_SIDE
        .get(transaction_type)
        .unwrap_or(OrderSide::Buy)
}

/// Strict inbound order-side translation (rejects unknown tokens).
pub fn try_order_side(transaction_type: &str) -> Result<OrderSide, BrokerError> {
    ANGEL_ORDER_SIDE.get(transaction_type).ok_or_else(|| {
        BrokerError::InvalidRequest(format!(
            "unsupported angelone transactiontype: {transaction_type}"
        ))
    })
}

/// Outbound canonical [`OrderSide`] → Angel One `transactiontype` wire token.
pub fn outbound_side(side: OrderSide) -> &'static str {
    ANGEL_ORDER_SIDE.wire_for(side).unwrap_or("BUY")
}

/// Angel One exchange-segment tokens → canonical [`Exchange`].
///
/// SmartAPI reports exchanges with bare segment codes (`NSE`, `BSE`, `NFO`,
/// `MCX`, `CDS`); every documented segment is enumerated and unknown segments
/// fall back to [`Exchange::Nse`].
pub const ANGEL_EXCHANGE: BrokerEnumMap<Exchange> = BrokerEnumMap::new(&[
    ("NSE", Exchange::Nse),
    ("BSE", Exchange::Bse),
    ("NFO", Exchange::Nfo),
    ("MCX", Exchange::Mcx),
    ("CDS", Exchange::Cds),
]);

/// Translate an Angel One exchange-segment token into the canonical exchange
/// (default NSE).
pub fn exchange(exchange: &str) -> Exchange {
    ANGEL_EXCHANGE.get(exchange).unwrap_or(Exchange::Nse)
}

/// Strict inbound exchange-segment translation (rejects unsupported tokens such as `BFO`).
pub fn try_exchange(exchange: &str) -> Result<Exchange, BrokerError> {
    ANGEL_EXCHANGE.get(exchange).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported angelone exchange: {exchange}"))
    })
}

/// Outbound canonical [`Exchange`] → Angel One `exchange` wire token.
pub fn outbound_exchange(exchange: Exchange) -> Result<&'static str, BrokerError> {
    ANGEL_EXCHANGE.wire_for(exchange).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported angelone exchange: {exchange:?}"))
    })
}

/// Angel One order-type tokens → order-type *shape*.
///
/// Angel One's limit/trigger prices ride on the wire record next to the token,
/// so the table maps to an [`OrderTypeKind`] discriminant and [`order_type`]
/// applies the decoded prices.
pub const ANGEL_ORDER_TYPE: BrokerEnumMap<OrderTypeKind> = BrokerEnumMap::new(&[
    ("MARKET", OrderTypeKind::Market),
    ("LIMIT", OrderTypeKind::Limit),
    ("STOPLOSS_MARKET", OrderTypeKind::StopLoss),
    ("STOPLOSS", OrderTypeKind::StopLoss),
    ("STOPLOSS_LIMIT", OrderTypeKind::StopLimit),
]);

/// Translate the Angel One order-type token + price/trigger trio into
/// [`OrderType`].
///
/// Unmapped order types default to [`OrderType::Market`], matching the
/// previous match-chain behavior.
pub fn order_type(
    order_type: &str,
    price: Option<Value>,
    trigger: Option<Value>,
) -> Result<OrderType, BrokerError> {
    let kind = ANGEL_ORDER_TYPE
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
    let kind = ANGEL_ORDER_TYPE.get(order_type).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported angelone ordertype: {order_type}"))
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
            "angelone order payload missing {field} for {order_type}"
        ))
    };
    let (price, trigger) = match kind {
        // Genuine wire zeros for MARKET are irrelevant to the order shape.
        OrderTypeKind::Market => (Price::ZERO, Price::ZERO),
        OrderTypeKind::Limit => (price.ok_or_else(|| missing("price"))?, Price::ZERO),
        OrderTypeKind::StopLoss => (Price::ZERO, trigger.ok_or_else(|| missing("triggerprice"))?),
        OrderTypeKind::StopLimit => (
            price.ok_or_else(|| missing("price"))?,
            trigger.ok_or_else(|| missing("triggerprice"))?,
        ),
    };
    Ok(kind.into_order_type(price, trigger))
}

/// Outbound [`OrderTypeKind`] → Angel One `ordertype` wire token.
pub fn outbound_order_type(kind: OrderTypeKind) -> &'static str {
    ANGEL_ORDER_TYPE.wire_for(kind).unwrap_or("MARKET")
}

/// Angel One SmartAPI product tokens → canonical [`Product`].
pub const ANGEL_PRODUCT: BrokerEnumMap<Product> = BrokerEnumMap::new(&[
    ("DELIVERY", Product::Delivery),
    ("INTRADAY", Product::Intraday),
    ("CARRYFORWARD", Product::Normal),
    // SmartAPI spells MTF `MARGIN`. First match wins outbound (`wire_for`);
    // `MTF` stays as an inbound-only alias.
    ("MARGIN", Product::Mtf),
    ("MTF", Product::Mtf),
]);

/// Strict inbound product translation (rejects unknown/unsupported tokens).
pub fn try_product(product: &str) -> Result<Product, BrokerError> {
    ANGEL_PRODUCT.get(product).ok_or_else(|| {
        BrokerError::Rejected(format!("unsupported angelone producttype: {product}"))
    })
}

/// Outbound canonical [`Product`] → Angel One `producttype` wire token.
pub fn outbound_product(product: Product) -> Result<&'static str, BrokerError> {
    ANGEL_PRODUCT.wire_for(product).ok_or_else(|| {
        BrokerError::Rejected(format!("product {product:?} has no angelone product code"))
    })
}

/// Angel One SmartAPI `duration` (time-in-force) tokens → canonical [`TimeInForce`].
pub const ANGEL_TIF: BrokerEnumMap<TimeInForce> =
    BrokerEnumMap::new(&[("DAY", TimeInForce::Day), ("IOC", TimeInForce::Ioc)]);

/// Strict inbound duration translation (rejects unsupported tokens such as `GTD`).
pub fn try_tif(duration: &str) -> Result<TimeInForce, BrokerError> {
    ANGEL_TIF.get(duration).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported angelone duration: {duration}"))
    })
}

/// Outbound canonical [`TimeInForce`] → Angel One `duration` wire token.
pub fn outbound_tif(tif: TimeInForce) -> Result<&'static str, BrokerError> {
    ANGEL_TIF.wire_for(tif).ok_or_else(|| {
        BrokerError::InvalidRequest(
            "TimeInForce::Gtc is not supported by Angel One SmartAPI; use Day or Ioc".into(),
        )
    })
}
