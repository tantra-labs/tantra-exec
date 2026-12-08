# tantra-exec

**L2 Hand (Rust).** Rate limiter, freeze slicer, SOR/`ResilientRouter`, TOTP auth, hash-chained audit WAL.

## Invariants
* Gateways implement `BrokerExecutor`; slicers implement `OrderSlicer`.
* Per-broker token-bucket limits; freeze slicing (e.g. 5000 NIFTY -> 1800+1800+1400).
* Audit journal: fsynced JSONL segment WAL with SHA-256 chain, async (no sync I/O on Tokio workers).
* Headless TOTP session renewal; secrets redacted and zeroized.

## Required skills & rules
* Skills: `simplify` and `code-review` (reviewing subagent, after non-trivial implementation).
* Rules (`.agents/rules/`, read when touching matching files): build-discipline (`--profile prod`, `make prod` before finishing), testing-and-verification (tests only in `tests/`), architecture-and-coupling, interface-first-and-modularity, coding-and-ddd, scalability-and-concurrency, security-and-secrets.
* Always `gap-tracking` / `handoff-hygiene` when touching `docs/{gaps,plans}` or `HANDOFF.md`; `subagent-discipline` when delegating.
* Verify: `make -C tantra-exec check`, `make -C tantra-exec test`, `make -C tantra-exec prod`.
