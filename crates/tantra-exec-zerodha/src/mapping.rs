//! Zerodha Kite Connect v3 wire-token → canonical-enum mapping tables.
//!
//! Table-driven replacement for the ad-hoc per-broker match chains that
//! previously translated Kite's order status, side, order-type and exchange
//! tokens inside `lib.rs`/`ticker.rs`/`postback.rs`. Every Kite wire token an
//! adapter can meet is declared here once, as data; the REST, Ticker and
//! postback paths all look the same tables up through the small functions
//! below, and an unmapped token's fallback is documented on each table.
//!
//! Lookups are ASCII case-insensitive — Kite emits both `COMPLETE` and
//! `complete` in the wild.

use serde_json::Value;
use tantra_core::{Exchange, OrderSide, OrderStatus, OrderType, Price, Product, TimeInForce};
use tantra_exec_core::wiring::{BrokerEnumMap, OrderTypeKind};
use tantra_exec_core::{BrokerError, wire};

/// Kite Connect order-status tokens → canonical [`OrderStatus`].
///
/// Kite's acceptance/queueing statuses (`VALIDATION PENDING`, `OPEN PENDING`,
/// `TRIGGER PENDING`, the AMO queue legs) are all "accepted but not working"
/// and intentionally omitted: they fall back to [`OrderStatus::PendingNew`].
pub const KITE_ORDER_STATUS: BrokerEnumMap<OrderStatus> = BrokerEnumMap::new(&[
    ("COMPLETE", OrderStatus::Filled),
    ("REJECTED", OrderStatus::Rejected),
    ("CANCELLED", OrderStatus::Cancelled),
    ("OPEN", OrderStatus::New),
]);

/// Translate a Kite order-status token into the canonical status.
pub fn order_status(status: &str) -> OrderStatus {
    KITE_ORDER_STATUS
        .get(status)
        .unwrap_or(OrderStatus::PendingNew)
}

/// Strict inbound order-status translation (rejects unknown tokens).
pub fn try_order_status(status: &str) -> Result<OrderStatus, BrokerError> {
    KITE_ORDER_STATUS
        .get(status)
        .or_else(|| KITE_TICKER_STATUS.get(status))
        .ok_or_else(|| {
            BrokerError::InvalidRequest(format!("unsupported zerodha order status: {status}"))
        })
}

/// Kite Connect order-side (`transaction_type`) tokens → canonical [`OrderSide`].
pub const KITE_ORDER_SIDE: BrokerEnumMap<OrderSide> =
    BrokerEnumMap::new(&[("BUY", OrderSide::Buy), ("SELL", OrderSide::Sell)]);

/// Translate a Kite `transaction_type` token into the canonical side.
///
/// Unmapped tokens default to [`OrderSide::Buy`], matching Kite's lenient
/// parse of unknown transaction types.
pub fn order_side(transaction_type: &str) -> OrderSide {
    KITE_ORDER_SIDE
        .get(transaction_type)
        .unwrap_or(OrderSide::Buy)
}

/// Strict inbound order-side translation (rejects unknown tokens).
pub fn try_order_side(transaction_type: &str) -> Result<OrderSide, BrokerError> {
    KITE_ORDER_SIDE.get(transaction_type).ok_or_else(|| {
        BrokerError::InvalidRequest(format!(
            "unsupported zerodha transaction_type: {transaction_type}"
        ))
    })
}

/// Outbound canonical [`OrderSide`] → Kite `transaction_type` wire token.
pub fn outbound_side(side: OrderSide) -> &'static str {
    KITE_ORDER_SIDE.wire_for(side).unwrap_or("BUY")
}

/// Kite Connect exchange tokens → canonical [`Exchange`].
///
/// `BFO` folds into [`Exchange::Bse`] and `BCD` into [`Exchange::Cds`] (the
/// canonical enum has no separate BSE-derivative variants). Unknown tokens are
/// rejected by [`try_exchange`]; they are never rewritten to NSE.
pub const KITE_EXCHANGE: BrokerEnumMap<Exchange> = BrokerEnumMap::new(&[
    ("NSE", Exchange::Nse),
    ("BSE", Exchange::Bse),
    ("NFO", Exchange::Nfo),
    ("CDS", Exchange::Cds),
    ("BFO", Exchange::Bse),
    ("BCD", Exchange::Cds),
    ("MCX", Exchange::Mcx),
]);

/// Outbound Kite Connect exchange tokens (includes `NFO` and `CDS` for margin/basket APIs).
pub const KITE_OUTBOUND_EXCHANGE: BrokerEnumMap<Exchange> = BrokerEnumMap::new(&[
    ("NSE", Exchange::Nse),
    ("BSE", Exchange::Bse),
    ("NFO", Exchange::Nfo),
    ("MCX", Exchange::Mcx),
    ("CDS", Exchange::Cds),
]);

/// Translate a Kite exchange token into the canonical exchange.
///
/// Returns `None` for unknown segments; callers must reject or log, never
/// rewrite to another exchange.
pub fn exchange(exchange: &str) -> Option<Exchange> {
    KITE_EXCHANGE.get(exchange)
}

/// Strict inbound exchange translation (rejects unknown tokens).
pub fn try_exchange(exchange: &str) -> Result<Exchange, BrokerError> {
    KITE_EXCHANGE.get(exchange).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported zerodha exchange: {exchange}"))
    })
}

/// Outbound canonical [`Exchange`] → Kite wire token.
pub fn outbound_exchange(exchange: Exchange) -> Result<&'static str, BrokerError> {
    KITE_OUTBOUND_EXCHANGE.wire_for(exchange).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported zerodha exchange: {exchange:?}"))
    })
}

/// Kite Connect order-type tokens → order-type *shape*.
///
/// Kite's limit/trigger prices ride on the wire record next to the token, so
/// the table maps to an [`OrderTypeKind`] discriminant and [`order_type`]
/// applies the decoded prices.
pub const KITE_ORDER_TYPE: BrokerEnumMap<OrderTypeKind> = BrokerEnumMap::new(&[
    ("MARKET", OrderTypeKind::Market),
    ("LIMIT", OrderTypeKind::Limit),
    ("SL-M", OrderTypeKind::StopLoss),
    ("SL", OrderTypeKind::StopLimit),
]);

/// Translate the Kite order-type token + price/trigger trio into [`OrderType`].
///
/// Unmapped Kite varieties (CO/BO/meta) default to [`OrderType::Market`],
/// matching the previous match-chain behavior.
///
/// Never fabricates prices: LIMIT requires `price`, SL-M requires `trigger`,
/// SL requires both; a missing/unparseable required value is an error.
/// MARKET ignores both (Kite sends a genuine wire `0` price for MARKET).
pub fn order_type(
    order_type: &str,
    price: Option<Value>,
    trigger: Option<Value>,
) -> Result<OrderType, BrokerError> {
    let kind = KITE_ORDER_TYPE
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
    let kind = KITE_ORDER_TYPE.get(order_type).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported zerodha order_type: {order_type}"))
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
            "zerodha order payload missing {field} for {order_type}"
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

/// Outbound [`OrderTypeKind`] → Kite `order_type` wire token.
pub fn outbound_order_type(kind: OrderTypeKind) -> &'static str {
    KITE_ORDER_TYPE.wire_for(kind).unwrap_or("MARKET")
}

/// Kite Connect product tokens → canonical [`Product`].
///
/// Cover (`CO`) and bracket (`BO`) are order varieties, not plain product codes,
/// and are intentionally excluded so unsupported combinations fail closed.
pub const KITE_PRODUCT: BrokerEnumMap<Product> = BrokerEnumMap::new(&[
    ("CNC", Product::Delivery),
    ("MIS", Product::Intraday),
    ("NRML", Product::Normal),
    ("MTF", Product::Mtf),
]);

/// Strict inbound product translation (rejects unknown/variety tokens such as `CO`/`BO`).
pub fn try_product(product: &str) -> Result<Product, BrokerError> {
    KITE_PRODUCT
        .get(product)
        .ok_or_else(|| BrokerError::Rejected(format!("unsupported zerodha product: {product}")))
}

/// Outbound canonical [`Product`] → Kite `product` wire token.
pub fn outbound_product(product: Product) -> Result<&'static str, BrokerError> {
    KITE_PRODUCT.wire_for(product).ok_or_else(|| {
        BrokerError::Rejected(format!("product {product:?} has no zerodha product code"))
    })
}

/// Kite Connect validity (time-in-force) tokens → canonical [`TimeInForce`].
pub const KITE_TIF: BrokerEnumMap<TimeInForce> =
    BrokerEnumMap::new(&[("DAY", TimeInForce::Day), ("IOC", TimeInForce::Ioc)]);

/// Strict inbound validity translation (rejects unsupported tokens such as `GTD`).
pub fn try_tif(validity: &str) -> Result<TimeInForce, BrokerError> {
    KITE_TIF.get(validity).ok_or_else(|| {
        BrokerError::InvalidRequest(format!("unsupported zerodha validity: {validity}"))
    })
}

/// Outbound canonical [`TimeInForce`] → Kite `validity` wire token.
///
/// `TimeInForce::Gtc` requires an explicit `validity_ttl_minutes > 0` (mapped
/// to `TTL`), so calling `outbound_tif(TimeInForce::Gtc)` without a TTL fails
/// closed with [`BrokerError::InvalidRequest`].
pub fn outbound_tif(tif: TimeInForce) -> Result<&'static str, BrokerError> {
    KITE_TIF.wire_for(tif).ok_or_else(|| {
        BrokerError::InvalidRequest(
            "TimeInForce::Gtc on Zerodha requires explicit validity_ttl_minutes > 0".into(),
        )
    })
}

/// Kite Ticker order-update statuses that translate to a canonical status.
///
/// The Ticker's ack vocabulary extends the REST one with the acceptance/queue
/// legs. Fill, reject and cancel statuses are *not* in this table — the Ticker
/// stream dispatches those as events, not statuses — so `get` returns `None`
/// for them.
pub const KITE_TICKER_STATUS: BrokerEnumMap<OrderStatus> = BrokerEnumMap::new(&[
    ("OPEN", OrderStatus::New),
    ("OPEN PENDING", OrderStatus::PendingNew),
    ("PUT ORDER REQ RECEIVED", OrderStatus::PendingNew),
    ("VALIDATION PENDING", OrderStatus::PendingNew),
    ("AMO QUEUE PENDING", OrderStatus::PendingNew),
    ("TRIGGER PENDING", OrderStatus::PendingNew),
    ("AMO CANCEL PENDING", OrderStatus::PendingNew),
]);

/// Translate a Kite Ticker order-status token into an optional canonical
/// status (`None` for statuses the stream dispatches as events).
pub fn ticker_status_event(status: &str) -> Option<OrderStatus> {
    KITE_TICKER_STATUS.get(status)
}

/// Kite order `variety` URL token for a canonical [`tantra_core::OrderVariety`].
///
/// `SuperBracket` and `ForeverGtt` have no `/orders/{variety}` route on Kite
/// (GTT is a separate API) and are rejected.
pub fn kite_variety(variety: tantra_core::OrderVariety) -> Result<&'static str, BrokerError> {
    use tantra_core::OrderVariety as V;
    match variety {
        V::Regular => Ok("regular"),
        V::Amo => Ok("amo"),
        V::Cover => Ok("co"),
        V::Iceberg => Ok("iceberg"),
        V::Auction => Ok("auction"),
        V::SuperBracket | V::ForeverGtt => Err(BrokerError::InvalidRequest(format!(
            "zerodha does not support order variety {variety:?} on /orders"
        ))),
    }
}

/// Inbound Kite `variety` token → URL-safe variety token (validated allowlist).
pub fn kite_variety_token(token: &str) -> Result<&'static str, BrokerError> {
    match token {
        "regular" => Ok("regular"),
        "amo" => Ok("amo"),
        "co" => Ok("co"),
        "iceberg" => Ok("iceberg"),
        "auction" => Ok("auction"),
        other => Err(BrokerError::InvalidRequest(format!(
            "unsupported zerodha order variety: {other}"
        ))),
    }
}
