# 0016 — No Vault / cloud secret-manager `CredentialStore`

**Status**: open
**Filed**: 2026-12-03 — split out of closed gap 0012 (root gap 0011) · **Kind**: deployment · **Severity**: low

## What's stubbed or hardcoded

`tantra-exec-auth` ships `EnvCredentialStore` (`TANTRA_{BROKER}_{FIELD}` with `_FILE`
indirection), `FileCredentialStore` (k8s mounted-secret layout), `MemoryCredentialStore` and the
feature-gated `KeyringCredentialStore`. There is no store that fetches credentials directly from
HashiCorp Vault or a cloud secret manager (AWS Secrets Manager, GCP Secret Manager), so those
deployments must project secrets into files or env vars first (a Vault Agent / CSI driver sidecar).

## Why

Gap 0012 asked for a Vault-backed store. The file and `_FILE` stores cover the sidecar/CSI
deployment pattern, which is enough for current deployments; a native client needs a live Vault
to test against and an auth-method decision (k8s service-account JWT vs AppRole), neither of which
exists yet.

## How to close it

1. Add a `VaultCredentialStore` behind a `vault` cargo feature implementing `CredentialStore`
   over the KV v2 HTTP API (`reqwest` with explicit timeouts, TLS verification on), reading
   `secret/data/tantra/{broker}` into `BrokerCredentials` with `SecretString` fields.
2. Support k8s auth (service-account JWT login) and token renewal; never log response bodies.
3. Tests against a local HTTP stub in `tests/` (KV v2 read, 403, 404 → `Ok(None)`, timeout).

## Related

- Root gap 0011 (closed by this batch); `crates/tantra-exec-auth/src/credentials.rs`.
- Root plan 0022 (secrets in deployment).
