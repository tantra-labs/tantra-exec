# HANDOFF — tantra-exec

**Status** (2026-12-28): no open plans or gaps. Last work: session gateway, `InMemorySessionLease`, egress checks and supervised ticker (`dad177b`, root plan 0028); reconciled fills from the trade book (gap 0019); one audit sink (`06276e3`).
**Repo**: `tantra-exec` · **Branch**: `main`

## Phase / Slice Status

- Nothing in flight. Live broker connection is `tantra-runtime` gap 0053 (operator credentials).
- `RiskGatedExecutor` lets reducing exits through after a daily-loss halt (`3560a60`), but live execution does not use it yet: `ExecutionActor::with_exec_stack` has no production caller (only tests).

## Decisions & Discoveries

- No new `BrokerError` or `ExchangeEvent` variants: tantra-runtime `dispatch.rs` matches `BrokerError` exhaustively, and tantra-runtime `exec.rs` / tantra-ffi `paper.rs` match `ExchangeEvent` exhaustively. Deposits live on their own tape (`deposits()`); unsupported basket margin is `InvalidRequest`.
- Paper basket margin refuses short-opening legs (no SPAN). Defined-risk spread capital comes from tantra-market `evaluate_option_structure`.
- Zerodha basket margin uses the executor's default `product`; Upstox and Angel One do not implement it.
- WASM: exec-core declares a trimmed tokio; exec-paper adds wasm-target `getrandom` features.
- Adapter fill ids are `{order_id}:{cumulative}`; `ReconcilingStream`, the SOR and the ledger's fill-id dedupe rely on that.
- `BrokerTrade` / `fetch_trades` is Zerodha only; runtime must seed algo ids after restart (`ReconcilingStream::seed_algo_id`).
- Upstox strips `-EQ`/`-BE` to the bare symbol; it can switch to `InstrumentId::canonical_listing` after root plan 0033.

## Immediate Next Step

- None queued.

## Operating Invariants

- Canonical profile `prod` (`make prod`, `cargo test --workspace --profile prod`).
- Tests live in `tests/`; zero floats in financial paths; `PaperExchange` takes explicit timestamps.
- `tantra-exec-paper` has no `tokio`/`std::fs`/OS threads in `[dependencies]`.
