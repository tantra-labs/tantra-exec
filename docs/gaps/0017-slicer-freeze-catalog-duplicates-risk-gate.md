# 0017 — Slicer freeze catalog duplicates the risk gate's `freeze_limits`

**Status**: open
**Filed**: 2026-12-03 — leftover of root gap 0013 · **Kind**: duplication · **Severity**: medium

## What's stubbed or hardcoded

`crates/tantra-exec-router/src/slicer/freeze.rs` `FreezeLimitCatalog` holds its own per-instrument freeze quantities, separate from the shared `RiskEngine` `freeze_limits` (loaded by `tantra-runtime` `risk_reference`, gap 0039). Related unfiled duplicates in other repos: REST `orders.rs` lot/tick/collar rules and paper MIS (consumer `tantra-runtime`).

## Why

Two freeze sources can disagree: the gate may approve a quantity the slicer splits differently, or the slicer may slice against a stale limit while the gate enforces a newer smaller one.

## How to close it

1. Make the slicer read freeze limits from the engine (a read-only port on `SharedRiskEngine`, or limits passed in by the composition root) and delete `FreezeLimitCatalog`'s own table.
2. Test: loading a freeze limit into the engine changes the slice size with no slicer-side config.
3. Track the REST `orders.rs` lot/tick/collar and paper MIS duplicates in `tantra-runtime/docs/gaps/` when picked up.

Cited by root gap 0013.
