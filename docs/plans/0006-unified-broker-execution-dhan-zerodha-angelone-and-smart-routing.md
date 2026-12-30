# 0006 — Unified Broker Execution ACL (`DhanHQ v2`, `Zerodha Kite v3`, `AngelOne SmartAPI v2`) and Smart Routing Pipeline

**Status**: Proposed (2026-12-30)  
**Master Plan**: root [`0037`](../../../docs/plans/0037-systematic-categorized-api-architecture.md)  
**Target Scope**: `tantra-exec` (`tantra-exec-core`, `tantra-exec-auth`, `tantra-exec-router`, new `tantra-exec-dhan`, `tantra-exec-zerodha`, `tantra-exec-angelone`, `tantra-exec-upstox`, `tantra-exec-paper`)

---

## 0. Executive Summary & Objective

Make `tantra-exec` (L2 Execution Hand) the **single, production-hardened, SEBI-compliant execution and broker-session anti-corruption layer** for the entire platform across Categories `C1`, `C4`, `C5`, `C6`, `C7`, and `C10`: ship `tantra-exec-dhan` (unblocking live readiness `runtime 0053`), expand `BrokerExecutor` and `ResilientRouter` to cover full modify, cancel-all, position-aware smart orders, BUY-before-SELL baskets, GTT/Forever (`Single` & `Oco`), Super/Bracket orders, single/basket margin calculators, funds/holdings/day-tradebook, position conversion, and broker kill switches, while fixing severe correctness bugs in Zerodha, AngelOne, Upstox, partial-fill VWAP decoding, `FreezeLimitCatalog`, `RiskGatedExecutor`, and `tantra-exec-auth`.

---

## 1. Context & Gaps Covered

| Gap | Summary |
|---|---|
| [`0021`](../gaps/0021-missing-dhan-executor-and-broker-port-surface-expansion.md) | Build `tantra-exec-dhan` (DhanHQ v2 orders, Super Orders, HTTP/1.1 Forever Orders, margin calculators, fundlimit, holdings, position conversion, kill switch, static IP & `/v2/RenewToken`/TOTP auth, Order WS, HTTP-401 rate-limit classifier) and expand `BrokerExecutor` + `ResilientRouter` to full `C1`/`C4`–`C7` parity |
| [`0022`](../gaps/0022-zerodha-nfo-cds-angelone-rms-partial-fill-vwap-and-crypto-bugs.md) | Fix Zerodha `NFO`/`CDS` inbound mapping, variety-aware modify/cancel & MCX contract-count scaling; fix AngelOne `getRMS` object bug, `"MARGIN"`=MTF mapping, non-loopback headers, ambiguous-POST `ordertag` reconciliation & 2-rule OCO GTT; fix Upstox `trigger_price` wipe; fix cumulative partial-fill price bug across all streams; fix `FreezeLimitCatalog` `Exchange::Nfo`, `RiskGatedExecutor` global lock, hand-rolled crypto in `tantra-exec-auth`, and broker-native eDIS |

---

## 2. Component Specifications & Phases

### Phase 1 — Expanded `BrokerExecutor` Port, Smart Order Coordinator & Bug Closure (`0021`, `0022`)
1. **Complete `BrokerExecutor` & `ResilientRouter` Surface**:
   - Upgrade `modify_order(&self, &ModifyRequest)` and `cancel_order(&self, &CancelRequest)` to carry full variety/trigger/leg/type fields (`core 0024`); implement `BrokerExecutor` on `ResilientRouter`.
   - Add `cancel_all_orders`, `place_smart_order` (per-`(account, instrument, product)` async mutex, generation-stamped position cache, fail-closed on position-read error), `place_basket` (**BUY-before-SELL** margin ordering + paced sub-batches), `place_gtt` / `modify_gtt` / `cancel_gtt` / `fetch_gtts`, `place_super_order` / `modify_super_leg` / `cancel_super_leg`, `estimate_order_margin` / `estimate_basket_margin`, `fetch_holdings`, `fetch_day_trades`, `convert_position`, `set_broker_kill_switch`, and 3-state `health_check() -> SessionHealth::{Valid, Expired, Inconclusive}`.
2. **Critical Execution, Stream, Lock & Crypto Fixes (`0022`)**:
   - Fix `KITE_EXCHANGE` (`zerodha/src/mapping.rs:80-97`) for `"NFO"`, `"BFO"`, `"CDS"`, `"BCD"`, `"MCX"`, and convert Kite MCX contract counts <-> units at the adapter edge; lookup order `variety` before Kite/Angel modify & cancel.
   - Fix AngelOne `getRMS` object parsing (`angelone/src/lib.rs:873`), `"MARGIN"` -> `Product::Mtf` (`CARRYFORWARD` -> `Product::Normal`), real egress `X-ClientLocalIP`/`X-ClientPublicIP`/`X-MACAddress` headers, `ordertag` orderbook reconciliation on empty HTTP 200 bodies, and atomic 2-rule OCO GTT emulation.
   - Fix Upstox `modify_order` (`upstox/src/lib.rs:781`) preserving `trigger_price` and `validity`.
   - Compute exact incremental partial-fill execution price `(cum_qty * avg_now - prev_qty * avg_prev) / delta_qty` across Zerodha postback/ticker, AngelOne Order WS, Upstox WS, and Dhan Order WS.
   - Map F&O freezes to `Exchange::Nfo` (with current NSE lot sizes) in `FreezeLimitCatalog` (`slicer/freeze.rs:438-464`), release `RiskGatedExecutor` mutex before awaiting network I/O (keying locks per `(account, instrument, product)`), delete `tantra-exec-core`'s duplicate `BracketTracker`/`PositionSide`, replace hand-rolled crypto (`tantra-exec-auth/src/crypto.rs`) with audited `sha1`/`sha2`/`hmac`/`data-encoding` crates, and replace fictional `HttpCdslGateway` with broker-native eDIS/DDPI ports.

### Phase 2 — `tantra-exec-dhan` v2 Production Adapter (`0021`)
- Implement full DhanHQ v2 ACL: `POST/PUT/DELETE/GET /v2/orders` (converting bare `SL-M` -> SEBI MPP-snapped `STOP_LOSS` limit to avoid `DH-906`, 25-char `correlationId`, segment-safe `securityId` via `BrokerSymbolRef`), `/v2/super/orders`, `/v2/forever/orders` (**pinned to HTTP/1.1** around AWS ELB HTTP/2 `301` bug, per-leg PUT), `/v2/margincalculator` & `/multi`, `/v2/fundlimit` (handling `"availabelBalance"` typo), `/v2/holdings`, `/v2/positions` & `/v2/positions/convert`, `/v2/trades`, `/v2/killswitch`, `/v2/ip/setIP`, 4 auth flows (`generate-consent`/`consumeApp-consent`, PIN+TOTP `generateAccessToken`, JWT, `GET /v2/RenewToken`), `DH-904`/`805` HTTP-401 rate-limit classifier, and `wss://api-order-update.dhan.co` + postback deduplicator.

### Verification
- Wire-mock contract tests for Dhan v2, Zerodha Kite v3, AngelOne SmartAPI v2, and Upstox v2 (including partial-fill VWAP, rate-limit HTTP 401/403 classification, HTTP/1.1 Forever Orders, and NFO/MCX/CDS mappings) in `tests/`, `cargo fmt --check`, `cargo clippy --workspace --all-targets --profile prod -- -D warnings`, `make prod`.
