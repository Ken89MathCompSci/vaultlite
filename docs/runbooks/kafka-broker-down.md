# Runbook: Kafka broker/cluster unavailable
**Symptoms:** outbox age alert; relay logs "kafka flush timed out"; reconcile silent.
**Impact:** Core postings keep succeeding (outbox buffers). Downstream feeds stale. **No money at risk.**
**Diagnose:** `SELECT count(*), min(created_at) FROM outbox WHERE published_at IS NULL;` · broker health · relay logs.
**Mitigate:** restore brokers; relay resumes automatically (rollback+retry). Do NOT delete outbox rows.
**Verify:** outbox backlog drains; reconcile prints `RECONCILE OK`; no DRIFT after catch-up.
**Prevent:** RF=3, min.insync=2, alert on outbox age before consumers notice.
**Observed in drill:** TODO (time to detect / recover)
