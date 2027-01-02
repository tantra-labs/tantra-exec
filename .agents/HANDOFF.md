# HANDOFF — tantra-exec

**Status** (2027-01-02): plan `0006` and gaps `0021`/`0022` closed; only gap `0023` (root plan `0038` Wave R2) remains open. `DhanExecutor` covers orders, HTTP/1.1 Forever Orders (`/v2/forever/orders`), Super Orders (`/v2/super/orders`), single/basket margin calculators, fundlimit, holdings, positions/convert, day trades, kill switch, `RenewToken`, `setIP`, and `DH-904`/`DH-805` HTTP-401 rate-limit classification.
**Repo**: `tantra-exec` · **Branch**: `main`

## Phase / Slice Status

- **Done 2027-01-02 (plan 0006 / root plan 0037)**: `build_http1_client` in `tantra-exec-auth`, `DhanExecutor` complete (`cancel_all_orders`, `estimate_order_margin`, Forever/Super orders, `renew_token`, `set_static_ip`, `DH-904`/`805` ordering fix); closed `plan 0006` and gaps `0021`, `0022`.
- **Open**: gap `0023` (`FileCredentialVault`, `BrokerCredentialSchema`, `tantra-exec-openalgo`).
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
