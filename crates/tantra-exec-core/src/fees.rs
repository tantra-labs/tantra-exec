//! Broker fill fee parsing and statutory fee-estimation fallback.
//!
//! Live broker feeds and trade books may carry itemized or total fee fields
//! (`brokerage`, `stt`, `exchange_charges`, `gst`, `stamp_duty`, `sebi_charges`,
//! `fee`, `charges`, `fee_breakdown`). When a broker payload omits fees, an
//! optional [`FeeSchedulePort`] supplies the statutory estimate; `Money::zero_inr()`
//! is used only when neither the broker payload nor an estimator provides fees.

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

use tantra_core::ports::{FeeEstimateRequest, FeeProduct, FeeSchedulePort};
use tantra_core::{
    Exchange, FeeBreakdown, InstrumentId, InstrumentKind, Money, OrderSide, Price, Product,
    Quantity,
};

use crate::wire;

/// Optional fee fields deserialized from a broker order, postback, WS, or
/// trade-book payload.
///
/// All numeric fields are decoded via [`wire::decimal_from_json`] (exact
/// `Decimal`, zero floats). Negative values are ignored.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct WireFeeFields {
    /// Total fee reported by the broker.
    #[serde(default, alias = "fees")]
    pub fee: Option<Value>,
    /// Alternative total-charges field reported by some broker payloads.
    #[serde(default)]
    pub charges: Option<Value>,
    /// Broker commission.
    #[serde(default)]
    pub brokerage: Option<Value>,
    /// Securities Transaction Tax.
    #[serde(default)]
    pub stt: Option<Value>,
    /// Exchange transaction / turnover charges.
    #[serde(
        default,
        alias = "exchange_txn_charges",
        alias = "exchange_turnover_charges",
        alias = "transaction_charges"
    )]
    pub exchange_charges: Option<Value>,
    /// Goods and Services Tax.
    #[serde(default)]
    pub gst: Option<Value>,
    /// Stamp duty.
    #[serde(default)]
    pub stamp_duty: Option<Value>,
    /// SEBI turnover fees.
    #[serde(default, alias = "sebi_fees", alias = "sebi_turnover_charges")]
    pub sebi_charges: Option<Value>,
    /// Pre-structured canonical fee breakdown, when provided by the payload.
    #[serde(default)]
    pub fee_breakdown: Option<FeeBreakdown>,
}

impl WireFeeFields {
    /// Extract `(broker_fee, broker_breakdown)` from the deserialized wire fields.
    pub fn resolve(&self) -> (Option<Money>, Option<FeeBreakdown>) {
        let explicit_total = non_negative_money(self.fee.as_ref())
            .or_else(|| non_negative_money(self.charges.as_ref()));

        if let Some(bd) = self.fee_breakdown {
            let total = explicit_total.or_else(|| bd.total().ok());
            return (total, Some(bd));
        }

        let brokerage = non_negative_money(self.brokerage.as_ref());
        let stt = non_negative_money(self.stt.as_ref());
        let exchange_charges = non_negative_money(self.exchange_charges.as_ref());
        let gst = non_negative_money(self.gst.as_ref());
        let stamp_duty = non_negative_money(self.stamp_duty.as_ref());
        let sebi_charges = non_negative_money(self.sebi_charges.as_ref());

        let any_component = brokerage.is_some()
            || stt.is_some()
            || exchange_charges.is_some()
            || gst.is_some()
            || stamp_duty.is_some()
            || sebi_charges.is_some();

        if any_component {
            let bd = FeeBreakdown {
                brokerage: brokerage.unwrap_or_else(Money::zero_inr),
                stt: stt.unwrap_or_else(Money::zero_inr),
                exchange_charges: exchange_charges.unwrap_or_else(Money::zero_inr),
                gst: gst.unwrap_or_else(Money::zero_inr),
                stamp_duty: stamp_duty.unwrap_or_else(Money::zero_inr),
                sebi_charges: sebi_charges.unwrap_or_else(Money::zero_inr),
                dp_charges: Money::zero_inr(), // DP charge: modeled by IndiaFeeSchedule (core gap 0023)
            };
            let total = explicit_total.or_else(|| bd.total().ok());
            return (total, Some(bd));
        }

        (explicit_total, None)
    }
}

fn non_negative_money(value: Option<&Value>) -> Option<Money> {
    let d = value.and_then(wire::decimal_from_json)?;
    if d.is_sign_negative() {
        return None;
    }
    Some(Money::inr(d))
}

/// Inputs required to resolve a fill's `fee` and `fee_breakdown`.
pub struct FillFeeInput<'a> {
    /// Total fee parsed from the broker payload, if any.
    pub broker_fee: Option<Money>,
    /// Itemized breakdown parsed from the broker payload, if any.
    pub broker_breakdown: Option<FeeBreakdown>,
    /// Optional statutory fee estimator used when the broker payload omits fees.
    pub estimator: Option<&'a dyn FeeSchedulePort>,
    /// Traded instrument.
    pub instrument: &'a InstrumentId,
    /// Order side.
    pub side: OrderSide,
    /// Fill price.
    pub price: Price,
    /// Fill quantity.
    pub quantity: Quantity,
    /// Product taxonomy.
    pub product: Product,
}

/// Resolve `(fee, fee_breakdown)` for a live fill.
///
/// Precedence:
/// 1. Broker-reported `fee_breakdown` (and `broker_fee` or `breakdown.total()`).
/// 2. Broker-reported total `fee` (`fee_breakdown` stays `None`).
/// 3. Configured [`FeeSchedulePort`] statutory estimate.
/// 4. Explicit fallback `(Money::zero_inr(), None)`.
pub fn resolve_fill_fees(input: FillFeeInput<'_>) -> (Money, Option<FeeBreakdown>) {
    if let Some(bd) = input.broker_breakdown {
        let total = input
            .broker_fee
            .or_else(|| bd.total().ok())
            .unwrap_or_else(Money::zero_inr);
        return (total, Some(bd));
    }
    if let Some(fee) = input.broker_fee {
        return (fee, None);
    }
    if let Some(estimator) = input.estimator {
        let instrument_kind = infer_instrument_kind(input.instrument);
        let req = FeeEstimateRequest {
            instrument: input.instrument.clone(),
            instrument_kind,
            side: input.side,
            price: input.price,
            quantity: input.quantity,
            product: map_fee_product(input.product, instrument_kind),
            commodity_class: None,
        };
        match estimator.estimate_order_fees(&req) {
            Ok(bd) => match bd.total() {
                Ok(total) => return (total, Some(bd)),
                Err(err) => {
                    tracing::warn!(
                        %err,
                        instrument = %input.instrument,
                        "fee breakdown total failed; falling back to zero fee"
                    );
                }
            },
            Err(err) => {
                tracing::warn!(
                    %err,
                    instrument = %input.instrument,
                    schedule = estimator.schedule_id(),
                    "fee estimator failed; falling back to zero fee"
                );
            }
        }
    }
    (Money::zero_inr(), None)
}

/// Infer [`InstrumentKind`] from an [`InstrumentId`] when a broker update does
/// not carry instrument master metadata.
pub fn infer_instrument_kind(instrument: &InstrumentId) -> InstrumentKind {
    match instrument.exchange() {
        Exchange::Nfo | Exchange::Mcx | Exchange::Cds => {
            let sym = instrument.symbol();
            if sym.ends_with("CE") || sym.ends_with("PE") {
                InstrumentKind::Option
            } else {
                InstrumentKind::Future
            }
        }
        _ => InstrumentKind::Equity,
    }
}

/// Map canonical [`Product`] and [`InstrumentKind`] to [`FeeProduct`].
pub fn map_fee_product(product: Product, kind: InstrumentKind) -> FeeProduct {
    match product {
        Product::Delivery | Product::Mtf => FeeProduct::Delivery,
        Product::Intraday | Product::CoverOrder | Product::BracketOrder => FeeProduct::Intraday,
        Product::Normal => match kind {
            InstrumentKind::Equity
            | InstrumentKind::Etf
            | InstrumentKind::Bond
            | InstrumentKind::Ipo
            | InstrumentKind::MutualFund
            | InstrumentKind::Other => FeeProduct::Delivery,
            InstrumentKind::Future
            | InstrumentKind::Option
            | InstrumentKind::Index
            | InstrumentKind::Fx
            | InstrumentKind::Commodity => FeeProduct::Carryforward,
        },
    }
}

/// Prorate a `Money` amount by `part / whole` using exact `Decimal` arithmetic.
///
/// Used when a single [`crate::BrokerTrade`] straddles the previously known
/// cumulative filled quantity during reconciliation.
pub fn prorate_money(amount: Money, part: Decimal, whole: Decimal) -> Option<Money> {
    if whole.is_zero() {
        return None;
    }
    let scaled = amount.amount().checked_mul(part)?.checked_div(whole)?;
    Some(Money::new(scaled, amount.currency()))
}

/// Prorate every component of a [`FeeBreakdown`] by `part / whole`.
pub fn prorate_breakdown(bd: FeeBreakdown, part: Decimal, whole: Decimal) -> Option<FeeBreakdown> {
    Some(FeeBreakdown {
        brokerage: prorate_money(bd.brokerage, part, whole)?,
        stt: prorate_money(bd.stt, part, whole)?,
        exchange_charges: prorate_money(bd.exchange_charges, part, whole)?,
        gst: prorate_money(bd.gst, part, whole)?,
        stamp_duty: prorate_money(bd.stamp_duty, part, whole)?,
        sebi_charges: prorate_money(bd.sebi_charges, part, whole)?,
        dp_charges: prorate_money(bd.dp_charges, part, whole)?,
    })
}
