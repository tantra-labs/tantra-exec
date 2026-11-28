# 0014 — Paper exchange has no SPAN/exposure margin model for short-opening legs

**Status**: open
**Scope**: `crates/tantra-exec-paper` (`PaperExchangeExecutor::estimate_basket_margin`)
**Plan**: follow-up to [`0005`](../plans/0005-paper-cashflow-deposits-and-basket-spread-margin-ports.md) (gap [`0013`](0013-paper-scheduled-deposits-and-multileg-margin-sequencer.md))

## What's stubbed

`PaperExchange` is a cash account: buys debit cash, sells credit it, and positions may go negative
with no margin blocked. `PaperExchangeExecutor::estimate_basket_margin` therefore prices only
cash-debit legs (buys at their limit or last price, and sells that reduce an existing long). A sell
that opens or extends a short position returns
`BrokerError::InvalidRequest("... paper exchange has no SPAN margin model (tantra-exec gap 0014)")`.

## Why

NSE F&O short margin is SPAN + exposure, computed by the clearing corporation from risk arrays
that the paper venue does not load. A notional-percentage stand-in would misstate a ₹10,000
vertical spread's capital need by an order of magnitude. Defined-risk spread capital is meanwhile
estimated from max loss by `tantra-market-pricing::evaluate_option_structure`.

## How to close it

1. Load NSE SPAN risk-parameter files (or a broker basket-margin snapshot) through a port, keyed by
   contract and trade date.
2. Compute per-leg SPAN + exposure and the hedged basket margin (spread benefit) in the paper venue.
3. Block margin on short-opening fills, release it on close, and reject orders that exceed free cash.
4. Add parity tests against recorded Zerodha `/margins/basket` replies.
