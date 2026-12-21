# 0018 — `tantra-exec-paper` depends on ledger and risk

**Status**: open (narrowed 2026-12-21; the `tantra-research` dependency is gone) · **Severity**: low
**Area**: `crates/tantra-exec-paper`

## What's left

Each remaining dependency is one import:
- `tantra-ledger`: `portfolio::{AccountFillError, AccountState}` in `src/paper.rs`. This is the position math; a copy would be worse than the dependency.
- `tantra-risk`: `RiskRefusal` in `src/mis.rs`.

Both are lower layers (L1), so neither breaks the layer rules.

## How to close it

1. Give `mis.rs` its own error type and drop `tantra-risk`; map to `RiskRefusal` in the caller.
2. Keep `tantra-ledger` and record that as the decision.

**Verification**: paper tests one by one; `check_fitness.py`; `make prod`.
