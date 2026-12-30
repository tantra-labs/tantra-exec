# 0021 — Missing `tantra-exec-dhan` crate and incomplete `BrokerExecutor` / `ResilientRouter` port surface

**Status**: open (2026-12-30)  
**Plan**: [`0006`](../plans/0006-unified-broker-execution-dhan-zerodha-angelone-and-smart-routing.md) (root [`0037`](../../../docs/plans/0037-systematic-categorized-api-architecture.md), root gap [`0036`](../../../docs/gaps/0036-split-rust-python-broker-stacks-and-asymmetric-coverage.md))

## What's stubbed or hardcoded

1. **No `tantra-exec-dhan` Crate**: Even though Dhan is the chosen live broker (`tantra-runtime` gap `0053`), `tantra-exec` has crates only for Zerodha, AngelOne, Upstox, and Paper (`tantra-exec-auth/src/credentials.rs:18-26` `BrokerName` omits `Dhan`).
2. **Incomplete `BrokerExecutor` Port (`crates/tantra-exec-core/src/executor.rs:73-199`)**:
   - `modify_order(&self, order_id: &str, new_price, new_quantity)` omits `new_trigger_price`, `new_order_type`, `new_tif`, `disclosed_qty`, `variety`, and `leg`; `cancel_order(&self, order_id: &str)` omits `variety` and `leg`.
   - Missing methods for `cancel_all_orders`, `fetch_holdings` (Demat holdings vs intraday `fetch_positions`), `fetch_day_trades` (full day tradebook; per-order `fetch_trades` is also stubbed in AngelOne, Upstox, and Paper), `convert_position`, `estimate_order_margin` (single order + brokerage charges; `estimate_basket_margin` is stubbed in AngelOne and Upstox), `place_gtt`/`modify_gtt`/`cancel_gtt`/`fetch_gtts`, `set_broker_kill_switch`, and 3-state `SessionHealth::{Valid, Expired, Inconclusive}`.
   - Callers still encode order structure as `Product::CoverOrder`/`BracketOrder`; migrate them to `OrderRequest.variety` (`OrderVariety::Cover`/`SuperBracket`, tantra-core gap 0024 closed `17f4aca`) so core can delete those `Product` variants.
   - `submit_bracket` and `modify_stop` are stubbed across all four existing executor crates (`zerodha`, `angelone`, `upstox`, `paper`).
   - `ResilientRouter` (`crates/tantra-exec-router/src/sor.rs:171`) does not implement `BrokerExecutor` and lacks smart target-position (`place_smart_order`) and BUY-before-SELL basket orchestration.

## Why

`tantra-exec` was scaffolded around single-leg regular orders on Zerodha/AngelOne/Upstox before DhanHQ v2 was selected for live deployment and before full `C1`/`C4`–`C7` broker parity was designed.

## How to close it

1. Expand `BrokerExecutor` (using `tantra-core` gap `0024` DTOs) and implement `BrokerExecutor` + `SmartOrderCoordinator` + BUY-before-SELL basket pacing on `ResilientRouter`.
2. Create `crates/tantra-exec-dhan` + `BrokerName::Dhan` in `tantra-exec-auth` implementing DhanHQ v2 orders (with SEBI MPP `SL-M` -> `STOP_LOSS` limit snapping and 25-char `correlationId`), `/v2/super/orders`, HTTP/1.1 `/v2/forever/orders`, `/v2/margincalculator[/multi]`, `/v2/fundlimit` (`"availabelBalance"` resilience), `/v2/holdings`, `/v2/positions[/convert]`, `/v2/trades`, `/v2/killswitch`, `/v2/ip/setIP`, `/v2/RenewToken` + TOTP `generateAccessToken`, HTTP-401 `DH-904/805` rate-limit classifier, and `wss://api-order-update.dhan.co`.
3. Wire GTT, batch margin, holdings, day tradebook, and position conversion on `tantra-exec-zerodha`, `tantra-exec-angelone`, `tantra-exec-upstox`, and `tantra-exec-paper` (`make prod`).
