# 0013 — `PaperExchange` lacks scheduled cash deposits and `BrokerExecutor` lacks basket margin / buy-first spread sequencing

**Status**: open
**Scope**: `crates/tantra-exec-core`, `crates/tantra-exec-paper`, `crates/tantra-exec-zerodha`
**Plan**: [`0005`](../plans/0005-paper-cashflow-deposits-and-basket-spread-margin-ports.md) (root [`0024`](../../../docs/plans/0024-autonomous-portfolio-aware-verifiable-research-platform.md), root gap [`0032`](../../../docs/gaps/0032-missing-cashflow-sip-simulation-and-options-capital-suitability.md))

## What's missing

1. **Fixed initial cash in `PaperExchange` (`SimExecutionPort`)**: Accounts are initialized once with `initial_cash` and cannot receive dated external contributions (`₹10,000/month × 24 months`) during a multi-year cash-flow backtest or paper simulation.
2. **No `estimate_basket_margin` or buy-first multi-leg spread sequencer**: On NSE F&O, submitting the short leg of a ₹10,000 vertical spread before the protective long leg fills demands `₹1,00,000+` naked SPAN+exposure margin; `BrokerExecutor` currently has neither a basket-margin preview method nor a protective-leg-first sequencer.

## Why

`PaperExchange` (`plan 0003`) and `BracketOrderSpec` (`gap 0003`) targeted single-instrument cash/bracket lifecycles rather than periodic savings inflows or hedged multi-leg option spreads.

## How to close it

1. Add `SimExecutionPort::deposit_cash` implemented on `PaperExchange` with exact `Money` currency checking and event-tape recording.
2. Add `BasketMarginEstimate` + `BrokerExecutor::estimate_basket_margin` and pure `sequence_hedged_spread_legs` (protective buy fills confirmed before short leg submission on entry; reversed on unwind).
3. Add `tests/cashflow_deposit_tests.rs` and `tests/multileg_spread_sequence_tests.rs`.
