//! Multi-leg basket submission sequencing.

use tantra_core::{OrderRequest, OrderSide};

/// Orders a multi-leg option basket into fill-gated submission waves (gap 0013).
///
/// Wave 0 holds every BUY, wave 1 every SELL (input order kept inside a wave). On entry the
/// protective long legs fill before the short legs are sent; on exit the buy-to-close of the short
/// legs fills before the longs are sold. Either way no transient naked short exists, so NSE never
/// blocks naked SPAN margin mid-sequence. The caller submits a wave, waits for every fill, then sends
/// the next. Empty waves are omitted. Not meant for cash-equity rotations, where selling first frees cash.
pub fn sequence_hedged_spread_legs(legs: &[OrderRequest]) -> Vec<Vec<OrderRequest>> {
    let (buys, sells): (Vec<_>, Vec<_>) =
        legs.iter().cloned().partition(|l| l.side == OrderSide::Buy);
    [buys, sells]
        .into_iter()
        .filter(|wave| !wave.is_empty())
        .collect()
}
