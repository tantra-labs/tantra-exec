# 0004 — tantra-exec design review (2026-11): idempotent submission, durable order state, secrets & audit integrity

**Status**: Phases A & B Implemented (`73e64a4`, `03d2006`, `2b30b2b`, `1066e57`); Phase C architectural refactors (R1–R6) deferred to Plan `0026` / Wave 3+
**Scope**: `tantra-exec` · **Umbrella**: root `docs/plans/0021-workspace-design-review-2026-11.md`

## 0. Executive Summary & Objective

The 2026-11 design review of `tantra-exec` found that the order path is not safe against ambiguous outcomes: the client order id never reaches the broker, timeouts are reported as plain transport errors, and the SOR fails over with the same request. Order correlation, slicer progress and session tokens live only in process memory, secrets are printable and not zeroized, and the audit WAL neither binds order fields into its hash nor is wired into any runtime.

Phases A and B closed all filed safety, idempotency, durable state, token-lifecycle, rate-limiter, order-normalisation, Vault, SPAN-margin, and audit-WAL gaps (`0004`–`0012`, `0014`, `0016`–`0017`). Remaining items are Phase C structural deduplication/ergonomics (`R1`–`R6`), coordinated with `tantra-runtime` and root Plan `0026`.

## 1. Context & Gaps Covered

| Gap | Title | Kind | Status |
|---|---|---|---|
| 0004 | Idempotent submit and unknown-outcome handling | design-flaw | closed (2026-11-25) |
| 0005 | Durable order-id map and reconcile on reconnect | design-flaw | closed (2026-12-02; durable store: `tantra-runtime` gap 0052) |
| 0006 | Slicer durable parent state, deterministic legs & injected clock | design-flaw | closed (`73e64a4`) |
| 0007 | Secret types: redaction and zeroize | design-flaw | closed (2026-12-03, `92dd2fa`) |
| 0008 | Session token lifecycle and refresh | design-flaw | closed (`03d2006`) |
| 0009 | Audit WAL integrity & async writer | design-flaw | closed (`2b30b2b`; runtime wiring: `tantra-runtime` gap 0033) |
| 0010 | Rate limiter design & `RateLimitStore` port | design-flaw | closed (`73e64a4`) |
| 0011 | Order normalisation: tick, lot, TIF, algo id | design-flaw | closed (`73e64a4`, `03d2006`) |
| 0012 | Credential sourcing and legacy env names | deployment | closed (2026-12-03, `c7879cc`) |
| 0014 | Paper exchange SPAN + exposure margin model | feature | closed (`1066e57`) |
| 0016 | Vault / KV v2 `CredentialStore` | deployment | closed (`03d2006`) |
| 0017 | Slicer freeze catalog reads `SharedRiskEngine` | duplication | closed (`73e64a4`) |

Remaining plan-only Phase C structural items:

- R1 — Broker metrics exposure and tracing export (provider side: `tantra-runtime` gap 0022).
- R2 — Adapter kit (`BrokerHttp`, generic reconnecting WS, `WireMap`) across Zerodha/Upstox/Angel One (`plan 0026`).
- R3 — Duplicate Kite WS clients and Python/Rust adapter copies (root gap 0017).
- R4 — Graceful drain, gateway singleton and static egress IP (`BrokerExecutor::shutdown`, root plan 0022).
- R5 — Strongly typed `BrokerError` payloads, `BrokerCapabilities`, `BrokerOrderId`.
- R6 — Split oversized modules (`executor.rs`, `paper.rs`).
