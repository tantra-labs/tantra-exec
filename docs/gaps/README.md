# Gaps Index — `tantra-exec`

Per workspace rule `.agents/rules/gap-tracking.md`:
- **Gaps** (`docs/gaps/XXXX-*.md`) are individual missing features, stubs, or rule violations.
- **Plans** (`docs/plans/XXXX-*.md`) are collections of gaps or multi-phase architectural features.
- When a gap is implemented and verified, remove the document from this
  directory and add its number to the "Closed Gaps" list below
  (details stay in the commit).

## Active Gaps

| # | Title | Area |
|---|---|---|
| [0021](0021-missing-dhan-executor-and-broker-port-surface-expansion.md) | Missing `tantra-exec-dhan` crate and incomplete `BrokerExecutor` / `ResilientRouter` port surface (plan `0006`, root plan `0037`) | `tantra-exec-{core,auth,router,dhan,zerodha,angelone,upstox,paper}` |
| [0022](0022-zerodha-nfo-cds-angelone-rms-partial-fill-vwap-and-crypto-bugs.md) | Zerodha `NFO`/`CDS` corruption, AngelOne `getRMS`/`"MARGIN"`/header bugs, Upstox trigger wipe, partial-fill VWAP bug, `FreezeLimitCatalog` `NFO` mismatch, global lock, and hand-rolled crypto (plan `0006`, root plan `0037`) | `tantra-exec-{zerodha,angelone,upstox,router,core,auth}` |
| [0023](0023-encrypted-credential-vault-and-openalgo-universal-gateway.md) | Missing encrypted `FileCredentialVault`, declarative `BrokerCredentialSchema` catalog, and `tantra-exec-openalgo` universal broker gateway (root plan `0038`) | `tantra-exec-{auth,core,openalgo}` |

## Closed Gaps

Closed and merged gaps are not listed here. Their records (closing commits, follow-ups) live in git history: `git log -p -- docs/gaps/README.md`. Numbers used so far, never reused: 0001, 0002, 0003, 0004, 0005, 0006, 0007, 0008, 0009, 0010, 0011, 0012, 0013, 0014, 0015, 0016, 0017, 0018, 0019, 0020.
