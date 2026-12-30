# Plans Index — `tantra-exec`

Per workspace rule `.agents/rules/gap-tracking.md`:
- **Gaps** are individual features (`docs/gaps/XXXX-*.md`).
- **Plans** are collections of gaps or multi-phase architectural features
  (`docs/plans/XXXX-*.md`).
- When implemented, plan documents are cleaned up from `docs/plans/` and
  recorded in this index.

## Active Plans

| # | Title | Target Scope | Status |
|---|---|---|---|
| [0006](0006-unified-broker-execution-dhan-zerodha-angelone-and-smart-routing.md) | Unified Broker Execution ACL (`DhanHQ v2`, `Zerodha Kite v3`, `AngelOne SmartAPI v2`) and Smart Routing Pipeline (`C1`, `C4`–`C7`, `C10`) | `tantra-exec-{core,auth,router,dhan,zerodha,angelone,upstox,paper}` | Proposed (2026-12-30; root plan `0037`) |

## Implemented Plans

Implemented, retired and superseded plans are not listed here. Their records (closing commits, follow-ups) live in git history: `git log -p -- docs/plans/README.md`. Numbers used so far, never reused: 0001, 0002, 0003, 0004, 0005.
