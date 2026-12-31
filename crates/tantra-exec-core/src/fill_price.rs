//! Incremental partial-fill pricing.
//!
//! Brokers report a CUMULATIVE `average_price` (VWAP over all fills so far).
//! An incremental fill report for `cum_qty - prev_qty` units must carry the
//! VWAP of just that increment, not the cumulative average.

use tantra_core::Price;

/// Price of the incremental fill between two cumulative snapshots.
///
/// Computes `(cum_qty*cum_avg - prev_qty*prev_avg) / (cum_qty - prev_qty)`.
///
/// - `prev_qty == 0` (or `prev_avg` unknown with no prior quantity): the
///   cumulative average is already the increment's price.
/// - `prev_qty > 0` with `prev_avg == None` (e.g. seeded after a reconnect):
///   the previous average is unknowable, so the cumulative average is the
///   best available figure and is returned unchanged.
/// - Returns `None` when `cum_qty <= prev_qty` (no new fill) or the derived
///   price is not strictly positive (inconsistent broker data).
pub fn incremental_fill_price(
    prev_qty: u64,
    prev_avg: Option<Price>,
    cum_qty: u64,
    cum_avg: Price,
) -> Option<Price> {
    if cum_qty <= prev_qty {
        return None;
    }
    if prev_qty == 0 {
        return Some(cum_avg).filter(|p| p.value().is_sign_positive() && !p.value().is_zero());
    }
    let Some(prev_avg) = prev_avg else {
        return Some(cum_avg);
    };
    let delta = rust_decimal::Decimal::from(cum_qty - prev_qty);
    let total = rust_decimal::Decimal::from(cum_qty).checked_mul(cum_avg.value())?;
    let prior = rust_decimal::Decimal::from(prev_qty).checked_mul(prev_avg.value())?;
    let price = total.checked_sub(prior)?.checked_div(delta)?;
    if price <= rust_decimal::Decimal::ZERO {
        return None;
    }
    Price::try_new(price).ok()
}
