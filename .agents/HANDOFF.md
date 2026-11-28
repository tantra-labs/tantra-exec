# HANDOFF — tantra-exec

**Status**: Plan 0005 implemented 2026-11-28 (gap 0013: `cebb4ba` core + paper, `5a2f242` Zerodha);
follow-up gap 0014 (paper SPAN margin) open; design-review gaps 0005–0012 open.
**Date**: 2026-11-28 · Repo: `tantra-exec` · Branch: `main`

## Phase / Slice Status

- **Plan 0005** (root plan 0024 Phase 1 L2):
  - `cebb4ba` — `BrokerExecutor::estimate_basket_margin` → `BasketMarginEstimate` (default
    `InvalidRequest`; forwarded by `Arc`, `RiskGatedExecutor`, `RateLimitedBroker`);
    `sequence_hedged_spread_legs` (fill-gated waves: all buys, then all sells);
    `PaperExchange::deposit_cash` + `CashDeposit` tape; paper basket margin for cash-debit legs.
  - `5a2f242` — Zerodha `POST /margins/basket?consider_positions=true&mode=compact` with an exact
    decimal JSON body; `request_kite` takes a `KiteBody`.
- Earlier: plan 0003 paper exchange (E1–E9, golden parity tape `tests/golden/paper_golden.json`),
  `SimExecutionPort`, Angel One adapter — see git history.

## Decisions & Discoveries

- No new `BrokerError` or `ExchangeEvent` variants: tantra-runtime `dispatch.rs` matches
  `BrokerError` exhaustively, and tantra-runtime `exec.rs` / tantra-ffi `paper.rs` match
  `ExchangeEvent` exhaustively. Deposits therefore live on their own tape (`deposits()`), and
  unsupported basket margin is `InvalidRequest` (same convention as `fetch_margins`).
- Paper basket margin refuses short-opening legs (no SPAN, gap 0014). Defined-risk spread capital
  comes from tantra-market `evaluate_option_structure` meanwhile.
- Zerodha basket margin uses the executor's default `product` (like `place_order`); Upstox and
  Angel One keep the default (not implemented).
- Paper cash is aggregate per `AccountId`, INR-only; no wall clock inside `PaperExchange`.
- WASM: exec-core declares a trimmed tokio; exec-paper adds wasm-target `getrandom` features.

## Immediate Next Step

- Root plan 0024 Phase 2 consumers (tantra-runtime plan 0014 `CashFlowSchedule` backtest uses
  `deposit_cash`), or gap 0014 / design-review gaps 0005–0012.

## Operating Invariants

- Canonical profile `prod` (`make prod`, `cargo test --workspace --profile prod`).
- Tests live in `tests/`; zero floats in financial paths; `PaperExchange` takes explicit timestamps.
- `tantra-exec-paper` has no `tokio`/`std::fs`/OS threads in `[dependencies]`.
