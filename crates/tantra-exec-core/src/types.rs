//! Canonical execution-domain value types: Indian product taxonomy and
//! broker-facing order/position/margin/health snapshots.
//!
//! All monetary and quantity fields use [`rust_decimal::Decimal`] backed
//! canonical types; wire serialization explicitly avoids floating-point.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use tantra_core::{
    FeeBreakdown, InstrumentId, Money, OrderSide, OrderStatus, OrderType, Price, Product, Quantity,
};

use crate::tag::DecodedOrderTag;

/// Broker wire-token mapping for the canonical [`Product`] (anti-corruption layer).
///
/// The taxonomy itself lives in `tantra-core` (workspace gap 0014); only the
/// per-broker tokens (Zerodha CNC/MIS/NRML/MTF, Upstox D/I/M/MTF, Angel One
/// DELIVERY/INTRADAY/CARRYFORWARD/MTF) belong here. Cover and bracket orders
/// have no plain product token: they are order varieties, so the mapping is
/// lossless-or-`None` rather than silently degraded.
pub trait ProductCodes: Sized + std::fmt::Debug + Copy {
    /// Zerodha Kite Connect v3 product code.
    fn zerodha(self) -> Option<&'static str>;
    /// Upstox v2 product code.
    fn upstox(self) -> Option<&'static str>;
    /// Angel One SmartAPI product code.
    fn angelone(self) -> Option<&'static str>;
    /// Broker token for the given adapter name ("zerodha", "upstox", "angelone").
    fn broker_token(self, broker: &str) -> Option<&'static str>;
    /// Broker token, or a typed rejection when the broker has no lossless mapping
    /// (cover/bracket orders are order varieties, not products).
    fn require_token(self, broker: &str) -> Result<&'static str, crate::error::BrokerError> {
        self.broker_token(broker).ok_or_else(|| {
            crate::error::BrokerError::Rejected(format!(
                "product {self:?} has no {broker} product code"
            ))
        })
    }
    /// Parse a Zerodha product token.
    fn from_zerodha(token: &str) -> Option<Self>;
    /// Parse an Upstox product token.
    fn from_upstox(token: &str) -> Option<Self>;
    /// Parse an Angel One product token.
    fn from_angelone(token: &str) -> Option<Self>;
}

impl ProductCodes for Product {
    fn zerodha(self) -> Option<&'static str> {
        match self {
            Self::Delivery => Some("CNC"),
            Self::Intraday => Some("MIS"),
            Self::Normal => Some("NRML"),
            Self::Mtf => Some("MTF"),
            Self::CoverOrder | Self::BracketOrder => None,
        }
    }

    fn upstox(self) -> Option<&'static str> {
        match self {
            Self::Delivery => Some("D"),
            Self::Intraday => Some("I"),
            Self::Normal => Some("M"),
            Self::Mtf => Some("MTF"),
            Self::CoverOrder | Self::BracketOrder => None,
        }
    }

    fn angelone(self) -> Option<&'static str> {
        match self {
            Self::Delivery => Some("DELIVERY"),
            Self::Intraday => Some("INTRADAY"),
            Self::Normal => Some("CARRYFORWARD"),
            Self::Mtf => Some("MARGIN"),
            Self::CoverOrder | Self::BracketOrder => None,
        }
    }

    fn broker_token(self, broker: &str) -> Option<&'static str> {
        match broker {
            "zerodha" => self.zerodha(),
            "upstox" => self.upstox(),
            "angelone" => self.angelone(),
            _ => None,
        }
    }

    fn from_zerodha(token: &str) -> Option<Self> {
        match token {
            "CNC" => Some(Self::Delivery),
            "MIS" => Some(Self::Intraday),
            "NRML" => Some(Self::Normal),
            "MTF" => Some(Self::Mtf),
            _ => None,
        }
    }

    fn from_upstox(token: &str) -> Option<Self> {
        match token {
            "D" => Some(Self::Delivery),
            "I" => Some(Self::Intraday),
            "M" => Some(Self::Normal),
            "MTF" => Some(Self::Mtf),
            _ => None,
        }
    }

    fn from_angelone(token: &str) -> Option<Self> {
        match token {
            "DELIVERY" => Some(Self::Delivery),
            "INTRADAY" => Some(Self::Intraday),
            "CARRYFORWARD" => Some(Self::Normal),
            // SmartAPI spells MTF `MARGIN`; `MTF` kept as an inbound alias.
            "MARGIN" | "MTF" => Some(Self::Mtf),
            _ => None,
        }
    }
}

/// Direction of a net broker position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PositionSide {
    /// Net long (bought above sold).
    Long,
    /// Net short (sold above bought, e.g. intraday/F&O short).
    Short,
    /// Square-off: no open exposure.
    Flat,
}

/// Current connection and session health of a broker adapter.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct BrokerHealth {
    /// Broker identifier
    pub broker: String,
    /// Whether the broker session is live and authenticated
    pub session_valid: bool,
    /// Authenticated user / client code (when known)
    pub authenticated_user: Option<String>,
    /// Round-trip latency observed during the health probe
    pub latency: Option<Decimal>,
    /// Human-readable detail (e.g. last error, session expiry)
    pub detail: String,
}

impl BrokerHealth {
    /// A healthy broker session with no authenticated user recorded.
    pub fn session_ok(broker: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            broker: broker.into(),
            session_valid: true,
            authenticated_user: None,
            latency: None,
            detail: detail.into(),
        }
    }
}

/// Classified session state of a broker adapter, derived from a health probe.
///
/// Distinguishes a definitively expired session (re-login required) from an
/// inconclusive probe (transport failure) so callers do not tear down a live session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SessionHealth {
    /// Session is live and authenticated.
    Valid,
    /// Session is definitively expired or unauthenticated.
    Expired,
    /// The probe could not decide (transport failure, unimplemented probe).
    Inconclusive {
        /// Why the probe was inconclusive.
        reason: String,
    },
}

/// One demat holding as reported by the broker holdings book.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BrokerHolding {
    /// Held instrument
    pub instrument: InstrumentId,
    /// ISIN, when reported
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub isin: Option<String>,
    /// Settled quantity
    pub quantity: Quantity,
    /// Quantity bought today and not yet settled (T+1)
    pub t1_quantity: Quantity,
    /// Average acquisition price
    pub average_price: Price,
    /// Last traded price, when reported
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_price: Option<Price>,
    /// Quantity pledged as collateral, when reported
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collateral_quantity: Option<Quantity>,
}

/// One execution (trade) of an order as reported by the broker trade book.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BrokerTrade {
    /// Broker-assigned trade ID
    pub trade_id: String,
    /// Broker-assigned order ID the trade belongs to
    pub order_id: String,
    /// Exact execution price
    pub price: Price,
    /// Executed quantity
    pub quantity: Quantity,
    /// Execution time
    pub timestamp: DateTime<Utc>,
    /// Total fee reported by the broker for this trade, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee: Option<Money>,
    /// Itemized fee breakdown reported by the broker for this trade, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fee_breakdown: Option<FeeBreakdown>,
}

/// Point-in-time snapshot of a single order resting at the broker
/// (from the broker order book / pending orders API).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OrderSnapshot {
    /// Broker-assigned order ID
    pub order_id: String,
    /// Client correlation ID (when recovered losslessly from broker tag or registry)
    pub client_order_id: Option<Uuid>,
    /// Exchange-assigned order ID (when reported by broker)
    pub exchange_order_id: Option<String>,
    /// Raw wire correlation tag returned by the broker (`tag` / `ordertag`),
    /// preserved alongside [`Self::client_order_id`] for compact 20-char tag matching.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    /// Traded instrument
    pub instrument: InstrumentId,
    /// Order direction
    pub side: OrderSide,
    /// Pricing instructions
    pub order_type: OrderType,
    /// Original order quantity
    pub quantity: Quantity,
    /// Quantity filled so far
    pub filled_quantity: Quantity,
    /// Limit price (None for market orders)
    pub price: Option<Price>,
    /// Trigger price (None for non-stop orders)
    pub trigger_price: Option<Price>,
    /// Lifecycle status
    pub status: OrderStatus,
    /// Indian product taxonomy
    pub product: Option<Product>,
    /// Snapshot timestamp
    pub timestamp: DateTime<Utc>,
    /// Broker-reported volume-weighted average price of this order's fills.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub average_price: Option<Price>,
}

impl OrderSnapshot {
    /// True when this order snapshot corresponds to `client_order_id`, matching
    /// either the parsed exact `client_order_id` or the broker wire `tag`.
    pub fn matches_client_order_id(&self, client_order_id: Uuid) -> bool {
        if self.client_order_id == Some(client_order_id) {
            return true;
        }
        self.tag
            .as_deref()
            .and_then(DecodedOrderTag::decode)
            .is_some_and(|decoded| decoded.matches(client_order_id))
    }
}

/// A net position as reported by the broker (Demat + intraday combined view).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BrokerPosition {
    /// Traded instrument
    pub instrument: InstrumentId,
    /// Indian product taxonomy
    pub product: Product,
    /// Direction of the net exposure
    pub side: PositionSide,
    /// Unsigned net quantity
    pub quantity: Quantity,
    /// Weighted average entry price
    pub average_price: Price,
    /// Realised P&L for the day
    pub realized_pnl: Option<Money>,
    /// Latest market price, when known
    pub last_price: Option<Price>,
}

impl BrokerPosition {
    /// Net open exposure (average price x quantity) in the venue's currency.
    pub fn notional(&self) -> Money {
        Money::notional(
            self.average_price,
            self.quantity,
            self.instrument.exchange().currency(),
        )
    }
}

/// Real-time available cash and margin balances reported by the broker.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BrokerMargins {
    /// Free cash available for new orders
    pub available_cash: Money,
    /// Margin currently used by open positions/orders
    pub used_margin: Money,
    /// Collateral (Demat pledge + F&O margainable stock)
    pub collateral: Money,
}
