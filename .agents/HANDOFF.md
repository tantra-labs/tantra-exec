# HANDOFF — tantra-exec

**Status**: Gap 0005 closed 2026-12-02 (`686d92f`, `8ce565e`, `35334df`, `f1dffbd`); gap 0014
(paper SPAN margin) and design-review gaps 0006–0012 open.
**Date**: 2026-12-22 · Repo: `tantra-exec` · Branch: `main`

## Latest: reconciled fills from the trade book (2026-12-22)

- Gap 0019 closed (this change): `BrokerTrade` / `BrokerExecutor::fetch_trades` (Zerodha only), exact reconciled fills, `EventSource::ReconciledEstimate` for derived ones, `ReconcilingStream::seed_algo_id`, no known-quantity advance after `MissingFillPrice`. Runtime must seed algo ids after restart.

## Prior batch: exits after the daily-loss halt (2026-12-22)

- `3560a60` (`tantra-runtime` plan 0017 D): when the gate refuses for the daily-loss limit or its halt, `RiskGatedExecutor::place_order` reads the inner broker's order book, then its positions, and lets an order that only closes what is held through `check_order_reducing`. Placements are serialised; an instrument held in more than one product is not closed this way; broker reads are bounded to 2 s. `submit_bracket` still uses the plain check. Live execution does not use this wrapper today (`ExecutionActor::with_exec_stack` has no caller).

## Phase / Slice Status

- **Gap 0005** (root gap 0010): `OrderCorrelationStore` port + in-memory store,
  `BrokerExecutionEvent::Unmatched` (no nil-UUID attribution on any stream or postback path),
  `ReconcilingStream` (order-book diff on start/reconnect), SOR ownership eviction + `rehydrate()`.
  Durable store and runtime wiring are `tantra-runtime` gap 0052.
- Earlier: plan 0005 (basket margin, spread sequencing, paper deposits: `cebb4ba`, `5a2f242`),
  plan 0003 paper exchange, Angel One adapter — see git history.

## Decisions & Discoveries

- No new `BrokerError` or `ExchangeEvent` variants: tantra-runtime `dispatch.rs` matches
  `BrokerError` exhaustively, and tantra-runtime `exec.rs` / tantra-ffi `paper.rs` match
  `ExchangeEvent` exhaustively. Deposits therefore live on their own tape (`deposits()`), and
  unsupported basket margin is `InvalidRequest` (same convention as `fetch_margins`).
- Paper basket margin refuses short-opening legs (no SPAN, gap 0014). Defined-risk spread capital
  comes from tantra-market `evaluate_option_structure` meanwhile.
- Zerodha basket margin uses the executor's default `product` (like `place_order`); Upstox and
  Angel One keep the default (not implemented).
- WASM: exec-core declares a trimmed tokio; exec-paper adds wasm-target `getrandom` features.
- `BrokerExecutionEvent` gained `Unmatched`; nothing outside this repo matches it today, so the new
  variant was safe (unlike `BrokerError` / `ExchangeEvent`, see above).
- Adapter fill ids are `{order_id}:{cumulative}`; `ReconcilingStream`, the SOR and the ledger's
  fill-id dedupe all rely on that convention.

## Immediate Next Step

- Design-review gaps 0006–0012 or gap 0014; consumer wiring of gap 0005 is `tantra-runtime` gap 0052.

## Operating Invariants

- Canonical profile `prod` (`make prod`, `cargo test --workspace --profile prod`).
- Tests live in `tests/`; zero floats in financial paths; `PaperExchange` takes explicit timestamps.
- `tantra-exec-paper` has no `tokio`/`std::fs`/OS threads in `[dependencies]`.
