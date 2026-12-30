# 0022 — Zerodha `NFO`/`CDS` corruption, AngelOne `getRMS`/`"MARGIN"`/header bugs, Upstox trigger wipe, partial-fill VWAP bug, `FreezeLimitCatalog` `NFO` mismatch, global lock, and hand-rolled crypto

**Status**: open (2026-12-30)  
**Plan**: [`0006`](../plans/0006-unified-broker-execution-dhan-zerodha-angelone-and-smart-routing.md) (root [`0037`](../../../docs/plans/0037-systematic-categorized-api-architecture.md))

## What's stubbed or hardcoded

1. **Zerodha Inbound `KITE_EXCHANGE` Corrupts `NFO` & `CDS` into `NSE`**: `crates/tantra-exec-zerodha/src/mapping.rs:80-97` omits `"NFO"` and `"CDS"` on inbound parsing, silently rewriting F&O/currency orders, positions, postbacks (`postback.rs:407`), and WS ticks (`ticker.rs:146`) to `Exchange::Nse`. `cancel_order` hardcodes `/orders/regular/{id}` (breaking `amo`/`co`/`iceberg`/`auction`), `fetch_margins` (`lib.rs:762`) drops the `commodity` segment, and MCX contract-count quantities are not scaled to/from units.
2. **AngelOne `getRMS` Always ₹0, `"MARGIN"` Trap & Loopback Headers**: `crates/tantra-exec-angelone/src/lib.rs:873-893` calls `data.as_array()` on SmartAPI `getRMS` (a JSON object), always returning ₹0 cash and hardcoded `collateral = 0`; `login.rs:593-595` & `angelone/src/lib.rs:479-481` send `127.0.0.1` and `00:00:00:00:00:00` (triggering `AB1010`/`AB1050`); `"MARGIN"` (= MTF on AngelOne, NOT NRML) and empty-body HTTP-200 `placeOrder` responses lack `ordertag` reconciliation.
3. **Upstox `modify_order` Wipes `trigger_price`**: `crates/tantra-exec-upstox/src/lib.rs:781` hardcodes `trigger_price: None` and `validity: "DAY"` on `PUT /order/modify`.
4. **Cumulative `average_price` Bug on Partial Fills**: `zerodha/src/{postback.rs:425,ticker.rs:368}`, `angelone/src/ws.rs:157`, and `upstox/src/ws.rs:189` stamp incremental `delta = filled - prev` fills with the broker's *cumulative* `average_price` instead of `(filled * avg_now - prev * avg_prev) / delta`.
5. **Freeze Slicer `Exchange::Nse` Bug & Global Async Mutex Across Network I/O**: `crates/tantra-exec-router/src/slicer/freeze.rs:438-464` maps `"NFO"`/`"CDS"` to `Exchange::Nse` (so `RiskEngine` misses `Exchange::Nfo` freeze limits and uses stale lot sizes), and `RiskGatedExecutor::place_order` (`tantra-exec-core/src/executor.rs:344-390`) holds `self.exits.lock().await` across network `place_order().await` while ignoring `order.product` in `closable()`.
6. **Hand-Rolled Crypto & Fictional eDIS**: `crates/tantra-exec-auth/src/crypto.rs:1-306` hand-rolls SHA-1/SHA-256/HMAC/Base32/Base64 (violating `AGENTS.md`), and `HttpCdslGateway` (`edis.rs:106-174`) posts plaintext `tpin` to a fictional `{base}/edis/authorize` URL.

## Why

Early broker crates were tested against simplified single-fill equity mocks without F&O/MCX/multi-fill golden vectors or cross-checking live SmartAPI/Kite/Upstox edge cases.

## How to close it

1. Fix `KITE_EXCHANGE` (`NFO`/`BFO`/`CDS`/`MCX`), MCX contract<->unit conversion, commodity margins, and variety lookup in `tantra-exec-zerodha`; fix `getRMS` object parsing, `"MARGIN"`=`Mtf`, real egress IP/MAC headers, HTTP-403 rate-limit classification, and `ordertag` orderbook reconciliation in `tantra-exec-angelone`; preserve `trigger_price`/`validity` in `tantra-exec-upstox`.
2. Track `(prev_filled_qty, prev_avg_price)` in `ExecutionStream` / `ReconcilingStream` to derive exact incremental fill prices; key `FreezeLimitCatalog` on `Exchange::Nfo`/`Exchange::Bse`/`Exchange::Mcx` with live master lot sizes; release `RiskGatedExecutor` locks before network I/O and deduplicate `BracketTracker`/`PositionSide`.
3. Replace `tantra-exec-auth/src/crypto.rs` with `sha1`, `sha2`, `hmac`, `subtle`, and `data-encoding`, and replace `HttpCdslGateway` with broker-native eDIS/DDPI status & authorization ports (`make prod`).
