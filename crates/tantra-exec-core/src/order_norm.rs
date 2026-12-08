//! Canonical order normalisation, tick/lot validation, and SEBI algo-id
//! enforcement (Gap 0011).
//!
//! Every outbound broker order is checked against an [`InstrumentSpec`]
//! (`tick_size`, `lot_size`) and SEBI algorithm-tag rules before wire
//! encoding, yielding a [`ValidatedOrder`] proof newtype.

use rust_decimal::{Decimal, RoundingStrategy};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::ops::Deref;

use tantra_core::{Exchange, InstrumentId, OrderRequest, OrderType, Price, Quantity};

use crate::decimal::quantity_to_u32_exact;
use crate::error::BrokerError;
use crate::tag::{KITE_TAG_MAX_LEN, OrderTag};

/// Maximum length of a SEBI `algo_id` (aligned with Kite/AngelOne 20-char cap).
pub const ALGO_ID_MAX_LEN: usize = KITE_TAG_MAX_LEN;

/// Instrument venue metadata controlling tick alignment and lot multiples.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct InstrumentSpec {
    /// Minimum price increment (e.g. `0.05` NSE equity, `0.01` BSE, `0.0001` FX).
    pub tick_size: Decimal,
    /// Minimum lot increment in shares/contracts (`>= 1`).
    pub lot_size: u32,
}

impl InstrumentSpec {
    /// Construct and validate an [`InstrumentSpec`].
    pub fn new(tick_size: Decimal, lot_size: u32) -> Result<Self, BrokerError> {
        if tick_size <= Decimal::ZERO {
            return Err(BrokerError::InvalidRequest(format!(
                "instrument tick_size must be positive, got {tick_size}"
            )));
        }
        if lot_size == 0 {
            return Err(BrokerError::InvalidRequest(
                "instrument lot_size must be at least 1".into(),
            ));
        }
        Ok(Self {
            tick_size: tick_size.normalize(),
            lot_size,
        })
    }

    /// Standard NSE cash-equity specification (`tick = 0.05`, `lot = 1`).
    pub fn nse_equity() -> Self {
        Self {
            tick_size: Decimal::new(5, 2),
            lot_size: 1,
        }
    }

    /// Standard BSE cash-equity specification (`tick = 0.01`, `lot = 1`).
    pub fn bse_equity() -> Self {
        Self {
            tick_size: Decimal::new(1, 2),
            lot_size: 1,
        }
    }

    /// Standard NSE currency-derivative specification (`tick = 0.0001`, `lot = 1`).
    pub fn currency_derivative() -> Self {
        Self {
            tick_size: Decimal::new(1, 4),
            lot_size: 1,
        }
    }

    /// Default exchange specification when an explicit instrument catalog entry
    /// is not provided.
    pub fn default_for(instrument: &InstrumentId) -> Self {
        match instrument.exchange() {
            Exchange::Bse => Self::bse_equity(),
            Exchange::Cds => Self::currency_derivative(),
            _ => Self::nse_equity(),
        }
    }
}

/// Strategy used by [`round_to_tick`] and [`normalize_order`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TickRounding {
    /// Round to nearest tick multiple (midpoint away from zero).
    Nearest,
    /// Round down to the nearest tick multiple at or below the input price.
    Floor,
    /// Round up to the nearest tick multiple at or above the input price.
    Ceil,
}

/// Round `price` to an exact multiple of `tick_size` using exact decimal math.
pub fn round_to_tick(
    price: Price,
    tick_size: Decimal,
    rounding: TickRounding,
) -> Result<Price, BrokerError> {
    if tick_size <= Decimal::ZERO {
        return Err(BrokerError::InvalidRequest(format!(
            "tick_size must be positive, got {tick_size}"
        )));
    }
    let val = price.value();
    if val <= Decimal::ZERO {
        return Err(BrokerError::InvalidRequest(format!(
            "price must be positive for tick rounding, got {val}"
        )));
    }
    let steps_exact = val / tick_size;
    let strategy = match rounding {
        TickRounding::Nearest => RoundingStrategy::MidpointAwayFromZero,
        TickRounding::Floor => RoundingStrategy::ToZero,
        TickRounding::Ceil => RoundingStrategy::AwayFromZero,
    };
    let mut rounded_steps = steps_exact.round_dp_with_strategy(0, strategy);
    if rounded_steps <= Decimal::ZERO {
        rounded_steps = Decimal::ONE;
    }
    let rounded_val = (rounded_steps * tick_size).normalize();
    Price::try_new(rounded_val)
        .map_err(|e| BrokerError::InvalidRequest(format!("invalid rounded price: {e}")))
}

/// Verify `price` is strictly positive and an exact multiple of `tick_size`.
pub fn validate_tick_aligned(price: Price, tick_size: Decimal) -> Result<(), BrokerError> {
    if tick_size <= Decimal::ZERO {
        return Err(BrokerError::InvalidRequest(format!(
            "tick_size must be positive, got {tick_size}"
        )));
    }
    let val = price.value();
    if val <= Decimal::ZERO {
        return Err(BrokerError::InvalidRequest(format!(
            "order price must be positive, got {val}"
        )));
    }
    if !(val / tick_size).fract().is_zero() {
        return Err(BrokerError::InvalidRequest(format!(
            "price {val} is not a multiple of tick_size {tick_size} (tick misalignment)"
        )));
    }
    Ok(())
}

/// Validate that `quantity` is a positive integer multiple of `lot_size`.
pub fn validate_lot(quantity: Quantity, lot_size: u32) -> Result<u32, BrokerError> {
    if lot_size == 0 {
        return Err(BrokerError::InvalidRequest(
            "lot_size must be at least 1".into(),
        ));
    }
    let qty = quantity_to_u32_exact(quantity.value())?;
    if !qty.is_multiple_of(lot_size) {
        return Err(BrokerError::InvalidRequest(format!(
            "quantity {qty} is not a multiple of lot size {lot_size}"
        )));
    }
    Ok(qty)
}

/// Enforce non-empty, length-capped (`<= ALGO_ID_MAX_LEN`), ASCII `[A-Za-z0-9_-]`
/// SEBI algorithm identifiers.
pub fn validate_algo_id(algo_id: &str) -> Result<&str, BrokerError> {
    if algo_id.is_empty() || algo_id.trim().is_empty() {
        return Err(BrokerError::InvalidRequest(
            "SEBI algo_id must not be empty".into(),
        ));
    }
    if algo_id != algo_id.trim() {
        return Err(BrokerError::InvalidRequest(
            "SEBI algo_id must not contain leading or trailing whitespace".into(),
        ));
    }
    if algo_id.len() > ALGO_ID_MAX_LEN {
        return Err(BrokerError::InvalidRequest(format!(
            "SEBI algo_id length {} exceeds max {ALGO_ID_MAX_LEN}",
            algo_id.len()
        )));
    }
    if !algo_id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(BrokerError::InvalidRequest(format!(
            "SEBI algo_id `{algo_id}` contains invalid characters (allowed: A-Z, a-z, 0-9, '-', '_')"
        )));
    }
    Ok(algo_id)
}

/// An [`OrderRequest`] proven valid against an [`InstrumentSpec`] and SEBI
/// algorithm tagging rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidatedOrder {
    inner: OrderRequest,
    spec: InstrumentSpec,
    tag: OrderTag,
    quantity_u32: u32,
}

impl ValidatedOrder {
    /// Validate an [`OrderRequest`] strictly against `spec` without modifying prices.
    pub fn validate(req: OrderRequest, spec: &InstrumentSpec) -> Result<Self, BrokerError> {
        validate_order(req, spec)
    }

    /// Normalize limit/trigger prices to `spec.tick_size` using `rounding`, then
    /// validate lot size and SEBI `algo_id`.
    pub fn normalize(
        req: OrderRequest,
        spec: &InstrumentSpec,
        rounding: TickRounding,
    ) -> Result<Self, BrokerError> {
        normalize_order(req, spec, rounding)
    }

    /// Underlying canonical [`OrderRequest`].
    pub fn as_request(&self) -> &OrderRequest {
        &self.inner
    }

    /// Consume the proof wrapper and return the canonical [`OrderRequest`].
    pub fn into_inner(self) -> OrderRequest {
        self.inner
    }

    /// The [`InstrumentSpec`] used during validation.
    pub fn spec(&self) -> &InstrumentSpec {
        &self.spec
    }

    /// Validated correlation + algo tag.
    pub fn tag(&self) -> &OrderTag {
        &self.tag
    }

    /// Broker-specific wire tag complying with the broker's charset/length cap.
    pub fn wire_tag_for_broker(&self, broker: &str) -> String {
        self.tag.encode_for_broker(broker)
    }

    /// Exact integral share/contract count verified against `spec.lot_size`.
    pub fn quantity_u32(&self) -> u32 {
        self.quantity_u32
    }
}

impl Deref for ValidatedOrder {
    type Target = OrderRequest;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// Validate `req` strictly against `spec`, rejecting misaligned ticks,
/// non-lot-multiple quantities, and empty/oversized/malformed `algo_id`.
pub fn validate_order(
    req: OrderRequest,
    spec: &InstrumentSpec,
) -> Result<ValidatedOrder, BrokerError> {
    let spec = InstrumentSpec::new(spec.tick_size, spec.lot_size)?;
    validate_algo_id(req.algo_id.as_str())?;
    let quantity_u32 = validate_lot(req.quantity, spec.lot_size)?;

    match req.order_type {
        OrderType::Market => {}
        OrderType::Limit(p) | OrderType::StopLoss(p) => {
            validate_tick_aligned(p, spec.tick_size)?;
        }
        OrderType::StopLimit { trigger, limit } => {
            validate_tick_aligned(trigger, spec.tick_size)?;
            validate_tick_aligned(limit, spec.tick_size)?;
        }
    }

    let tag = OrderTag::from_request(&req);
    Ok(ValidatedOrder {
        inner: req,
        spec,
        tag,
        quantity_u32,
    })
}

/// Round any limit/trigger prices in `req` to `spec.tick_size` using `rounding`,
/// then validate lot size and SEBI `algo_id`.
pub fn normalize_order(
    mut req: OrderRequest,
    spec: &InstrumentSpec,
    rounding: TickRounding,
) -> Result<ValidatedOrder, BrokerError> {
    let spec = InstrumentSpec::new(spec.tick_size, spec.lot_size)?;
    req.order_type = match req.order_type {
        OrderType::Market => OrderType::Market,
        OrderType::Limit(p) => OrderType::Limit(round_to_tick(p, spec.tick_size, rounding)?),
        OrderType::StopLoss(p) => OrderType::StopLoss(round_to_tick(p, spec.tick_size, rounding)?),
        OrderType::StopLimit { trigger, limit } => OrderType::StopLimit {
            trigger: round_to_tick(trigger, spec.tick_size, rounding)?,
            limit: round_to_tick(limit, spec.tick_size, rounding)?,
        },
    };
    validate_order(req, &spec)
}
