# 0023 — Missing encrypted `FileCredentialVault`, declarative `BrokerCredentialSchema` catalog, and `tantra-exec-openalgo` universal broker gateway

**Status**: open (2027-01-01)  
**Plan**: root [`0038`](../../../docs/plans/0038-research-workbench-dynamic-ui-and-broker-bridge.md)

## What's stubbed or hardcoded

1. **Startup env-only credential loading**: `tantra-exec-auth` reads broker credentials strictly from `TANTRA_{BROKER}_{FIELD}` / `_FILE` environment variables at startup; there is no encrypted-at-rest `CredentialVault` supporting runtime/UI onboarding, rotation, or masked status inspection without server restarts.
2. **No machine-readable `BrokerCredentialSchema`**: Broker auth adapters do not export typed field descriptors (`api_key`, `api_secret`, `client_id`, `totp_secret`, `redirect_url`, `egress_ip`, auth flow mode, capability flags) needed to render dynamic connector forms in L5 UI/CLI.
3. **No universal gateway for non-compiled retail brokers**: Supporting any broker outside Dhan, Zerodha, AngelOne, and Upstox currently requires writing and compiling a new Rust crate; there is no `tantra-exec-openalgo` ACL speaking the OpenAlgo v1 REST/WS contract to unlock 20+ Indian retail brokers behind Tantra's `RiskGatedExecutor` and `AuditSink`.

## Why

Phase I (`Plan 0028`) targeted single-operator headless Dhan read-only startup via environment variables rather than interactive multi-broker research & execution onboarding.

## How to close it

1. Implement `FileCredentialVault` in `tantra-exec-auth` implementing `tantra_core::CredentialVault` using audited RustCrypto (`argon2` Argon2id + `aes-gcm` AES-256-GCM + `zeroize` `SecretString`), scoped per `(Caller, broker_id, account_id)` with `env/_FILE > vault` precedence and zero secret leakage in `Debug`/logs/status DTOs.
2. Export `BrokerCredentialSchema` + `BrokerCapabilities` descriptors for DhanHQ v2, Zerodha Kite v3, AngelOne SmartAPI v2, Upstox v2, and OpenAlgo.
3. Create `crates/tantra-exec-openalgo` implementing `BrokerExecutor` (`place_order`, `modify_order`, `cancel_order`, `place_smart_order`, `place_basket`, `fetch_holdings`, `fetch_positions`, `funds`, `health_check`) wrapped by `RiskGatedExecutor` + `FreezeLimitSlicer` + `tantra-exec-audit`, with wire-mock + negative security tests in `tests/`.
