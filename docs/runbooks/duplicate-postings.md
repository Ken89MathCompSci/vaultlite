# Runbook: suspected duplicate / double-applied postings
**Symptoms:** reconcile DRIFT, customer reports double debit, spike in `duplicate` outcome metric.
**Diagnose:** `SELECT client_batch_id, count(*) FROM posting_batches GROUP BY 1 HAVING count(*)>1;` (must be empty — UNIQUE)
→ if empty, the "duplicate" is a *different* client_batch_id from the caller: check client retry logic (fresh key per retry = bug).
**Mitigate:** post a compensating batch (never UPDATE/DELETE postings) with metadata linking original batch_id.
**Verify:** account balance correct; ledger-wide credits = debits; reconcile OK.
**Prevent:** document idempotency-key contract to client; client integration test using `chaos/duplicate_storm.py`.
