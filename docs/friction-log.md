# Friction log — "voice of the client" (keep adding; group into patterns)
| # | Where | Friction | Pattern | Proposed fix (tooling / docs / product) |
|---|---|---|---|---|
| 1 | Balances | Balance is SUM over all postings; slows with history | Performance cliff not visible until scale | Balance snapshots + documented capacity guidance |
| 2 | Scheduled hooks | Easy to write non-deterministic batch IDs → double accrual on rerun | Idempotency footguns | Helper `idempotency_key(account, period)` + lint/test harness |
| 3 | Contracts | No way to dry-run a hook against production-like data | Slow feedback loop | Contract simulation CLI |
| 4 | Outbox | At-least-once surprises Java consumers | Delivery semantics under-documented | Reference consumer + docs page |
