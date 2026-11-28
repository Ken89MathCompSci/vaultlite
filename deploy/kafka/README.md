# Kafka configuration

| | Local ([docker-compose.yml](../../docker-compose.yml)) | Production ([prod/](prod/)) |
|---|---|---|
| Broker | 1 × Redpanda | 3 × Kafka 3.9 brokers (KRaft) + 3 controllers, via the Strimzi operator |
| Zones | n/a | Brokers and controllers spread across 3 zones; `broker.rack` set from the zone label |
| Topic creation | `redpanda-init` service | `KafkaTopic` resource; `auto.create.topics.enable=false` |
| `ledger.postings.v1` | 6 partitions, RF 1 | 6 partitions, RF 3, `min.insync.replicas=2`, 7-day retention |
| Encryption | none (PLAINTEXT) | TLS (Strimzi cluster CA) |
| Authentication | none | SCRAM-SHA-512, one `KafkaUser` per service |
| Authorization | none | ACLs: relay may only write the topic; reconcile may only read it as group `reconcile` |
| Unclean leader election | default | disabled (prefer unavailability over losing acked postings) |
| Lag metrics | none | `kafkaExporter` (consumer-group lag for Prometheus) |

Client settings that don't depend on the environment (`acks=all`, idempotence, zstd compression, timeouts) are in
[relay.py](../../src/vaultlite/relay.py). Connection and security settings come from environment variables, read by
`kafka_client_config()` in [config.py](../../src/vaultlite/config.py), so the same image runs in both places.

## Files

- [prod/kafka-cluster.yaml](prod/kafka-cluster.yaml): `Kafka` cluster plus `controller` and `broker` node pools
- [prod/topics.yaml](prod/topics.yaml): `ledger.postings.v1`
- [prod/users.yaml](prod/users.yaml): `vaultlite-relay` and `vaultlite-reconcile` identities and ACLs

## Deploy

Prerequisite: the [Strimzi cluster operator](https://strimzi.io/quickstarts/) installed and watching the target
namespace. These manifests were written against Strimzi 0.45 / Kafka 3.9; check the `version` field against your
operator.

```bash
NS=vaultlite
kubectl apply -n $NS -f deploy/kafka/prod/kafka-cluster.yaml
kubectl wait -n $NS kafka/vaultlite-kafka --for=condition=Ready --timeout=600s
kubectl apply -n $NS -f deploy/kafka/prod/topics.yaml -f deploy/kafka/prod/users.yaml
kubectl apply -n $NS -f deploy/k8s/vaultlite.yaml
```

Everything goes in **one namespace**. Strimzi writes the cluster CA (`vaultlite-kafka-cluster-ca-cert`) and each
user's password (`vaultlite-relay`, `vaultlite-reconcile`) as Secrets in the Kafka namespace, and pods can only mount
Secrets from their own namespace. To run Kafka in a separate namespace, copy those Secrets across, for example with
External Secrets or reflector.

## How the numbers were chosen

- **3 brokers, RF 3, `min.insync.replicas=2`:** with `acks=all`, a posting event is acknowledged only once it is on two
  brokers in two zones. One broker or zone can fail with no acknowledged data lost and writes still accepted. Losing
  two makes the relay stop and retry rather than accept writes it can't protect. The outbox absorbs the backlog.
- **6 partitions:** the same as local. Throughput (target 120 postings/s ≈ 36 KB/s) would fit on one partition. The
  count is mainly headroom for more consumer replicas, and it can only go up later. Revisit it after the load test and
  after keying events by customer account (see the main README).
- **7-day retention:** long enough to replay a consumer after an incident or a bad deploy. Postgres, not Kafka, is the
  system of record.
- **Broker sizing (1 CPU, 4 GiB, 2 GiB heap, 100 GiB disk):** a starting point well above this workload. Kafka relies
  on the OS page cache, so the heap is kept at half the memory. Resize from load-test metrics.

## Managed alternative

On AWS MSK or Confluent Cloud the same settings apply: create the topic with RF 3 and `min.insync.replicas=2`, disable
auto-create, and set the client environment variables (MSK SCRAM uses `SASL_SSL` + `SCRAM-SHA-512`, with credentials
held in Secrets Manager). Only `prod/` is replaced; the app needs no change.
