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

## Decisions (2026-12-22, root plan 0027 step 3)

- **Port**: `BrokerTrade { trade_id, order_id, price: Price, quantity: Quantity, timestamp }` in `tantra-exec-core` `types.rs`, and `BrokerExecutor::fetch_trades(order_id)` with a default `Err(BrokerError::InvalidRequest(..))` like the other optional reads (never an empty list). `RateLimitedExecutor` forwards it on the read budget. Zerodha implements it (`GET /orders/{order_id}/trades`); Angel One, Upstox and paper keep the default.
- **Exact fills**: `reconcile()` fetches the trades of each order whose filled quantity grew. When the trades add up exactly to the snapshot's filled quantity, one reconciled fill is emitted per trade beyond the known quantity (a trade across the boundary contributes only its excess), with the trade's price and time and fill id `{order_id}:{cumulative}` as today. Otherwise, or when the read fails, the derived fill is the fallback.
- **Estimate marker**: the derived fill comes with a new `EventSource::ReconciledEstimate` (not a new field, so `SourcedEvent` literals elsewhere still build).
- **Algo id**: `KnownOrder` keeps the order's algo id, learned from stream fills and from a new `ReconcilingStream::seed_algo_id(order_id, AlgoId)`; reconciled fills carry it. Broker tags hold only the client id, so they cannot supply it. The runtime must seed it after a restart: tracked in `tantra-runtime` (consumer gap).
- **No fill, no advance**: after `MissingFillPrice` neither `known.filled` nor the inner stream's cumulative fill advances, so a later price (order book or stream) still yields the fill. `UnknownOrder` still advances, so an order placed outside this system is reported once per change, not on every reconnect.
- **Fees** stay zero with no breakdown: broker trade books do not report charges; the journal books fees (`tantra-runtime` 0058).

## Related

- `tantra-runtime` gaps 0053 (consumer), 0058 (fee legs in the journal).
