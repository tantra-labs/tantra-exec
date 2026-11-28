# Plan 0005: Paper Exchange Cash-Flow Deposits, Basket Margin Estimation & Hedged Multi-Leg Sequencing

**Status**: Proposed (Planning-Only — No Code Landed)
**Date**: 2026-11-28
**Target Scope**: `tantra-exec-core`, `tantra-exec-paper`, `tantra-exec-{zerodha,upstox,angelone}`
**Master Plan**: [`docs/plans/0024-autonomous-portfolio-aware-verifiable-research-platform.md`](../../../docs/plans/0024-autonomous-portfolio-aware-verifiable-research-platform.md)

## 0. Executive Summary & Objective

Equip Tier-L2 `tantra-exec` with (1) scheduled cash-flow deposit accounting on `SimExecutionPort` / `PaperExchange` for recurring SIP + swing simulations (`₹10,000/mo × 24m`), (2) `BrokerExecutor::estimate_basket_margin` so small-capital options (`₹10,000`) and equity baskets verify broker/paper margin before staging, and (3) deterministic **buy-protective-leg-first** multi-leg order sequencing so defined-risk vertical spreads never trigger transient naked-short margin rejections on Indian F&O exchanges.

## 1. Context & Gaps Covered

- [`docs/gaps/0013-paper-scheduled-deposits-and-multileg-margin-sequencer.md`](../gaps/0013-paper-scheduled-deposits-and-multileg-margin-sequencer.md)

## 2. Component Specifications & Phases

1. `tantra-exec-core/src/sim.rs` & `tantra-exec-paper`:
   - Add `deposit_cash(&mut self, account_id: &AccountId, amount: Money, ts_ns: i64, ref_tag: &str) -> Result<Money, SimError>` recording an auditable cash-inflow event on the account tape (`wasm32-unknown-unknown` clean).
2. `tantra-exec-core/src/lib.rs`:
   - Add `BrokerExecutor::estimate_basket_margin(&self, orders: &[Order]) -> Result<BasketMarginEstimate, BrokerError>` (defaulting to `PortError::Unavailable`-mapped `BrokerError::Unsupported` when a broker lacks a basket-margin endpoint; implemented on `PaperExchangeExecutor` and Zerodha `/margins/basket`).
   - Add pure `sequence_hedged_spread_legs(legs: &[Order]) -> Vec<Order>` ordering long option protective legs ahead of short legs on entry (and short legs ahead of long legs on exit) with fill-confirmation gating.
