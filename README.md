# व्यापार・执行 tantra-exec

> *Execution Gateway: First-party broker executors, headless TOTP auth, freeze slicer, Smart Order Router (SOR), and hash-chained audit journal.*

Production order routing, smart slicing, and broker protocol adapters.

## Workspace Subcrates (9 crates)

- `tantra-exec` — Facade re-exporting member crates (until Plan `0025` Phase 6)
- `tantra-exec-core` — Canonical `BrokerExecutor` ports, execution stream, exact wire/decimal helpers, and strict-priority token-bucket rate limiter (`wasm32`-compatible)
- `tantra-exec-paper` — Deterministic `wasm32`-compatible paper execution simulator
- `tantra-exec-router` — Pre-broker execution orchestration (`slicer` SEBI freeze/Iceberg/TWAP chunkers + `router` SOR with latency/fee minimization, circuit breakers, and SEBI OTR balancing)
- `tantra-exec-auth` — Headless TOTP multi-factor authentication manager
- `tantra-exec-audit` — Fsynced, SHA-256 hash-chained JSONL segment audit journal with SEBI Annexure export
- `tantra-exec-zerodha` — Zerodha Kite execution adapter (REST + postback + ticker stream)
- `tantra-exec-upstox` — Upstox execution adapter (REST + portfolio WebSocket feed)
- `tantra-exec-angelone` — Angel One SmartAPI execution adapter (scaffold stub — see `docs/gaps/0001-angelone-adapter.md`)

## Build & Test

```bash
make prod
make check
make test
```

## Docs

- `docs/design/` — architecture + per-crate code references reflecting the source.
- `docs/gaps/` — open gaps (Angel One adapter stub, audit storage reconciliation).
- `docs/plans/` — active and implemented engineering plans.

License: AGPL-3.0.
