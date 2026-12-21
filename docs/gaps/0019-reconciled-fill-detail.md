# 0019 — Fills recovered from the order book lack fee, algo id and exact price

**Status**: open
**Filed**: 2026-12-21, from the review of `tantra-runtime` gap 0053 · **Severity**: medium
**Area**: `crates/tantra-exec-core/src/reconcile.rs` (`ReconcilingStream::reconcile_one`)

## What's stubbed or hardcoded

A fill missed by the stream is derived from the difference between the order book and the known state:

- `algo_id` is empty, `fee` is zero and `fee_breakdown` is `None`. The stored fill and the order's fee total are then wrong, and the SEBI algo id is missing from the audit trail.
- The price is `(average * filled - known notional) / missed quantity`. The broker's average is rounded, and that error is multiplied by `filled / missed quantity`. A small missed fill on a large order can be off by several ticks.
- After an update without a usable price (`UnmatchedReason::MissingFillPrice`) the known quantity still advances, so the fill is not derived later when the broker does report a price. The runtime halts trading on it; only a newly seeded stream recovers it.

## Why

Recovered fills feed the portfolio, tax lots and the audit trail like any other fill.

## How to close it

1. Add an optional trade-book port (`fetch_trades(order_id)`) and build recovered fills from the broker's own trades: exact price, quantity and time. Keep the derived fill as the fallback, marked as an estimate.
2. Carry the order's algo id into the derived fill (from the snapshot tag or the caller's seed).
3. Do not advance the known quantity when no fill was emitted.

**Verification**: `tests/` cases for a small missed fill on a large order, a price that arrives later, and the algo id; `make prod`.

## Related

- `tantra-runtime` gaps 0053 (consumer), 0058 (fee legs in the journal).
