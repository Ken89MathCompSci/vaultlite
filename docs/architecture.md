# Architecture notes  (replace TODOs with measured values)

## HA
- API: 3 replicas across zones, `maxUnavailable: 0`, readiness gated on DB. Relay: 2 replicas (SKIP LOCKED).
- Postgres: managed, multi-AZ synchronous standby. Kafka: 3 brokers, RF=3, min.insync.replicas=2, acks=all.
## DR
- RPO target ≤ 1 min: cross-region async replica + WAL archiving. RTO ≤ 15 min: runbook-driven promote + repoint.
- Measured RPO: TODO · Measured RTO: TODO · Last drill: TODO
## Capacity
Target: **120 posting batches/s at p99 < 100 ms.**

### Measured (`make load`, see [bench/loadtest.py](../bench/loadtest.py))
| Date | Env | Rate (target → achieved) | p50 / p99 | p99 deposit / transfer | Max outbox age | Event size | Bottleneck |
|---|---|---|---|---|---|---|---|
| TODO | local compose | 120 → TODO | TODO | TODO | TODO | TODO B | TODO |

Run long enough for history to build up (e.g. `--duration 1800`). A 60 s run won't show the O(n) balance effect below.

### Estimates (until replaced by measurements)
Assumes ~400 B per Kafka record (≈300 B JSON + overhead), uncompressed, RF 3 on 3 brokers, 7-day retention.

| | Per second | Per day | At 7-day retention |
|---|---|---|---|
| Events | 120 | 10.4 M | 72.6 M |
| Written to Kafka | 48 KB/s | 4.1 GB | 29 GB |
| Stored per broker (each holds every partition) | n/a | 4.1 GB | **29 GB ≈ 27% of 100 GiB** |
| Outbox rows in Postgres (pruned after 7 days) | 120 | 10.4 M, ~4–5 GB | ~30 GB steady state |

- **Kafka limit = broker disk:** 70% full at ~310 batches/s uncompressed (≈2.6× target); zstd typically gives 3–5×
  more. Partition throughput (~10 MB/s+) and network are <1% used.
- **Latency budget:** publish ≈ 5 ms linger + cross-zone ack. Idle payment→Kafka ≤ ~0.5 s (relay poll interval).
- **Kafka outage:** 2 brokers down → writes refused, relay backs off, postings still succeed. 1 h outage ≈ 432k outbox
  rows (~170 MB), drained in minutes.

### Predicted bottlenecks (to confirm with a long load run)
1. **Hot internal account:** every deposit locks `INTERNAL_SETTLEMENT` `FOR UPDATE`, so deposits run one at a time.
   Throughput ≈ 1 / (time the lock is held).
2. **O(n) balance under that lock:** `post_batch` computes `balance_of` for *every* account in the batch, including
   internal ones whose contract ignores it. `INTERNAL_SETTLEMENT` gains ~84 postings/s at target load, so its `SUM`
   grows by ~300k rows per hour, all while holding the lock. Expect deposit p99 to climb steadily during a long run.
   Fixes: skip the balance for contracts that don't use it (cheap), balance snapshots (roadmap step 2), and spreading
   settlement across several internal sub-accounts.
3. **No connection pool:** a new Postgres connection per request adds a few ms and caps concurrency at `max_connections`.
## Security
- Secrets via K8s Secret → move to external secrets manager; TLS everywhere; least-privilege DB role (INSERT/SELECT only on postings);
  postings append-only enforced by trigger (TODO); audit log of admin actions; network policies default-deny.
## Operability
- Alerts: outbox age > 30 s, consumer lag, 409/422 rate spike, reconcile DRIFT, DB replication lag,
  broker disk > 70%.
- Outbox retention: the relay deletes *published* rows older than `OUTBOX_RETENTION_HOURS` (default 168 = Kafka
  retention) every `OUTBOX_PRUNE_EVERY_S` (60 s), in batches of 5,000. Unpublished rows are never deleted. At much
  higher volume, switch to daily partitions of `outbox` and drop old partitions instead of deleting rows.
- Money invariants checked continuously: SUM(credits) = SUM(debits) per asset across the ledger.
