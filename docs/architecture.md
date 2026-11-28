# Architecture notes  (replace TODOs with measured values)

## HA
- API: 3 replicas across zones, `maxUnavailable: 0`, readiness gated on DB. Relay: 2 replicas (SKIP LOCKED).
- Postgres: managed, multi-AZ synchronous standby. Kafka: 3 brokers, RF=3, min.insync.replicas=2, acks=all.
## DR
- RPO target ≤ 1 min: cross-region async replica + WAL archiving. RTO ≤ 15 min: runbook-driven promote + repoint.
- Measured RPO: TODO · Measured RTO: TODO · Last drill: TODO
## Capacity
- Target 120 postings/s; load-test result: TODO (postings/s at p99 < 100 ms; bottleneck: TODO)
- Known limit: balance = SUM(postings) is O(n) per account → add snapshots.
## Security
- Secrets via K8s Secret → move to external secrets manager; TLS everywhere; least-privilege DB role (INSERT/SELECT only on postings);
  postings append-only enforced by trigger (TODO); audit log of admin actions; network policies default-deny.
## Operability
- Alerts: outbox age > 30 s, consumer lag, 409/422 rate spike, reconcile DRIFT, DB replication lag.
- Money invariants checked continuously: SUM(credits) = SUM(debits) per asset across the ledger.
