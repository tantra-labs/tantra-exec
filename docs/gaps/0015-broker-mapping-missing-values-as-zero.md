# 0015 — Broker mappings turn missing prices and quantities into zero

**Status**: open
**Filed**: 2026-12-03 — root gap 0012 follow-up (found while adding the fabricated-data grep gate) · **Kind**: design-flaw · **Severity**: high

## What's stubbed or hardcoded

The Rust broker adapters map an absent or unparseable wire value to `Price::ZERO` / `Quantity::ZERO` instead of
surfacing it as missing. This is the Rust twin of the Python adapters' closed gap
`tantra-adapters/docs/gaps` 0013 (`64cf83f`). Sites (as of 2026-12-03):

- `crates/tantra-exec-zerodha/src/mapping.rs` ~l.86, ~l.89 — `order_type(...)`: missing `price` / `trigger_price`
  → `Price::ZERO` before building a LIMIT / SL order.
- `crates/tantra-exec-zerodha/src/postback.rs` ~l.480 — fill price falls back to the limit price, then to
  `Price::ZERO`.
- `crates/tantra-exec-zerodha/src/ticker.rs` ~l.172 — order-update price filters out zero, then defaults to
  `Price::ZERO` again.
- `crates/tantra-exec-zerodha/src/lib.rs` ~l.542 and `crates/tantra-exec-upstox/src/lib.rs` ~l.720-725 —
  positions: `average_price` → `Price::ZERO`, `quantity` → `Quantity::ZERO` when the wire value is missing or invalid.
- `crates/tantra-exec-upstox/src/mapping.rs` ~l.98, ~l.101 and `crates/tantra-exec-upstox/src/ws.rs` ~l.201 — the
  same pattern as Zerodha's mapping and ticker.
- `crates/tantra-exec-angelone/src/lib.rs` ~l.579-580 — `modify_order` carries `Price::ZERO` into the modify
  request when the current order has no price or trigger.

Some of these may be legitimate wire conventions (Kite sends `0` as the price of a MARKET order). Each site needs to
be classified as either a real broker zero, kept and commented, or missing data, which then becomes an error or
`None`.

## Why

A zero average price or fill price flows into the OMS, the FIFO ledger and the risk engine's exposure as if it were
real: PnL, margin and price-collar checks then run on a number the broker never sent.
`.agents/rules/interface-first-and-modularity.md` §1.3 requires an explicit unavailable result instead of fake
defaults. Root gap 0012 covers fabricated data workspace-wide.

## How to close it

1. Classify each site. A real broker zero stays, with a comment citing the broker's wire documentation. Missing
   data becomes a typed `BrokerError` (e.g. a `MissingField` variant) or an `Option` in the snapshot type.
2. Fill and position mappings never emit `Price::ZERO` for an absent average or fill price.
3. Golden-vector tests per broker with partial payloads: a missing price or quantity gives the typed error or
   `None`, never zero.
4. Add the `unwrap_or(Price::ZERO)` / `unwrap_or(Quantity::ZERO)` pattern under `tantra-exec/crates/*/src` to the
   root gate `scripts/check-fabricated-data.sh`, with an allow-list for the documented wire-zero sites.

**Verification**: `cargo test -p tantra-exec-zerodha -p tantra-exec-upstox -p tantra-exec-angelone --profile prod`
(targeted test binaries), `cargo clippy --workspace --all-targets --profile prod -- -D warnings`, `make prod`.

## Related

- Root gap 0012 (fabricated data presented as real); `tantra-adapters` closed gap 0013 (Python equivalent).
- [0011](0011-order-normalisation-tick-lot-validity.md) (order mapping).
