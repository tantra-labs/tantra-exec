# 0018 — `tantra-exec-paper` still depends on risk, ledger and research

**Status**: open (2026-12-08)
**Area**: `crates/tantra-exec-paper/Cargo.toml` · **Severity**: low
**Plan**: root plan 0026 Phase 1.4 follow-up

## What's stubbed or hardcoded

`tantra-exec-paper` depends on `tantra-risk`, `tantra-ledger` and `tantra-research`. Tier rules want L2 exec to stay lean; `tantra-exec-core` is already optional behind `broker-adapter` (exec `05e3dbd`).

## How to close it

1. Evaluate removing the `tantra-ledger` edge first: list the ledger types used (lots, fees, journal) and whether `tantra-core` or a local port covers them.
2. If removable, move the types behind a core port or inject from the caller; otherwise record the reason here and narrow the gap.
3. Then review the `tantra-risk` and `tantra-research` edges the same way.
4. Ratchet the workspace fitness allowlist (`A1-A6`) when an edge is dropped.

## Verify

`cargo fmt --check`; `cargo clippy --workspace --all-targets --profile prod -- -D warnings`; paper tests one by one; `make prod`; workspace fitness gates.

## Dependencies

`tantra-ledger` / `tantra-core` (if a core port is needed).
