# Runbook: Kafka broker/cluster unavailable
**Symptoms:** outbox age alert; relay logs `RELAY delivery failed, retrying in Ns` (backoff grows to 30 s); reconcile silent.
**Impact:** Core postings keep succeeding (outbox buffers). Downstream feeds stale. **No money at risk.**
**Diagnose:** `SELECT count(*), min(created_at) FROM outbox WHERE published_at IS NULL;` · broker health · relay logs.
**Mitigate:** restore brokers; relay resumes automatically (rollback + backoff + retry). Do NOT delete outbox rows by
hand. The relay's retention prune only removes rows that were already published, so the backlog is safe however long
the outage lasts. Expect ~430k backlog rows per hour at 120/s.
**Verify:** outbox backlog drains; reconcile prints `RECONCILE OK`; no DRIFT after catch-up.
**Prevent:** RF=3, min.insync=2, alert on outbox age before consumers notice.
**Observed in drill:** TODO (time to detect / recover)
