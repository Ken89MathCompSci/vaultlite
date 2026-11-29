# vaultlite

Mini cloud-native core banking ledger built to rehearse a Forward Deployed Engineer engagement
(Thought Machine Vault-style: double-entry postings, product contracts, event streaming).
**Not Vault, not production code** — a vehicle for practising design-to-production thinking.

## Architecture

vaultlite is **three processes sharing one Postgres database and one Kafka topic**:

| # | Process | What it does | Code |
|---|---|---|---|
| 1 | **api** | Accepts money movements over HTTP and writes them to Postgres | [api.py](src/vaultlite/api.py), [ledger.py](src/vaultlite/ledger.py) |
| 2 | **relay** | Copies new events from the Postgres `outbox` table to Kafka | [relay.py](src/vaultlite/relay.py) |
| 3 | **reconcile** | Reads events from Kafka, keeps its own balances, and checks they match the api | [reconcile.py](src/vaultlite/consumers/reconcile.py) |

### The big picture

```mermaid
flowchart LR
    C([Client]) -->|"① POST /postings"| API[api]
    API -->|"② one transaction:<br/>postings + outbox row"| DB[(Postgres)]
    RELAY[relay] -->|"③ read new outbox rows"| DB
    RELAY -->|"④ publish event"| K[[Kafka]]
    K -->|"⑤ consume event"| REC[reconcile]
    REC -->|"⑥ compare balances"| API
```

Plain-text version:

```
  Client
    │ ① POST /postings
    ▼
┌────────┐ ② postings + outbox row  ┌────────────┐
│  api   │ ────(one transaction)──▶ │  Postgres  │
└────────┘                          └────────────┘
    ▲                                     │ ③ relay reads new outbox rows
    │                                     ▼
    │                               ┌────────────┐ ④ publish  ┌─────────┐
    │                               │   relay    │ ─────────▶ │  Kafka  │
    │                               └────────────┘            └─────────┘
    │                                                              │ ⑤ consume
    │  ⑥ GET /balance (drift check)  ┌─────────────┐               │
    └─────────────────────────────── │  reconcile  │ ◀─────────────┘
                                     └─────────────┘
```

### What happens to one payment

1. **Client sends a batch.** For example, "debit `INTERNAL_SETTLEMENT` 100, credit `S1` 100", with a unique
   `client_batch_id`.
2. **api validates it.** The batch must balance (debits = credits), amounts must be positive, and the idempotency key is
   required.
3. **api locks the accounts** (in sorted order to avoid deadlocks). If this `client_batch_id` was already applied, it
   returns `duplicate: true` and stops. Retries are safe.
4. **The product contract decides.** For example, a savings account can't go negative and a current account has a
   500 overdraft limit. A rule violation returns HTTP 409.
5. **api writes everything in one transaction:** the batch, its postings, and an **outbox** row describing the event.
   The ledger write and the event are saved together or not at all.
6. **relay publishes the outbox row to Kafka.** It marks the row published only after Kafka confirms. If it crashes
   first, the row is sent again (at-least-once delivery).
7. **reconcile consumes the event,** ignores it if it has seen that `batch_id` before, and updates its own copy of the
   balances. Every 50 events it asks the api for real balances and logs `RECONCILE OK` or `DRIFT`.

### Inside the api

The api is the only process that changes money; relay and reconcile only copy or check what it wrote.
[api.py](src/vaultlite/api.py) handles HTTP (parsing, status codes, metrics), and [ledger.py](src/vaultlite/ledger.py)
holds the ledger logic (locking, duplicate check, contract rules, database writes).

| Endpoint | Purpose |
|---|---|
| `POST /accounts` | Create an account with a product (`savings`, `current`, `internal`) |
| `POST /postings` | Move money (the 7 steps above) |
| `GET /accounts/{id}/balance` | Balance = sum of credits − sum of debits |
| `GET /healthz` / `GET /readyz` | Liveness / readiness (readiness checks Postgres) |
| `GET /metrics` | Prometheus counters (`vaultlite_batches_total{outcome}`) |

| Outcome of `POST /postings` | HTTP | Metric `outcome` |
|---|---|---|
| Applied | 200 | `ok` |
| Already applied (safe retry) | 200 | `duplicate` |
| Malformed, unbalanced, or unknown account | 422 | `invalid` |
| Blocked by a product rule | 409 | `rejected` |

What the api guarantees:
- **All-or-nothing:** the batch, its postings and the outbox event commit together, or the whole transaction rolls back.
- **Exactly-once effect:** the duplicate check runs while the accounts are locked, so concurrent retries of the same
  `client_batch_id` are serialized and only the first one writes.
- **No deadlocks:** accounts are always locked in sorted ID order.
- **No float money:** amounts are `Decimal`, stored as `numeric(20,4)`.

Known limits: the balance is an O(n) `SUM` over history (fixed by roadmap step 2), there is no connection pool and no
authentication, and amounts with more than 4 decimal places can be rounded after the balance check.

### Inside reconcile

reconcile stands in for a **downstream client system** (reporting, fraud, a general ledger) that learns about money
movements only from Kafka. Its job is to prove that **the event stream alone rebuilds the correct balances**. If its
numbers match the core's, the outbox → relay → Kafka pipeline lost nothing and double-counted nothing. All the code is in
[reconcile.py](src/vaultlite/consumers/reconcile.py).

**`ShadowLedger`** keeps a second copy of the balances in memory:
- `balances`: running balance per account. `seen`: every `batch_id` already applied.
- `apply(event)` ignores an event whose `batch_id` is in `seen` and returns `False`. Otherwise it adds each posting
  (credit +, debit −) and records the `batch_id`. This is what makes at-least-once delivery safe.
- `drift(core_balances)` returns only the accounts whose balance differs from the core's, e.g. `{"S1": Decimal("2")}`.

**`run()`** loops as consumer group `reconcile`, reading from the start of the topic, with automatic offset saving off:
1. Poll for the next message (1 s timeout).
2. Apply the event to the shadow ledger.
3. Save the offset **after** applying. A crash in between means Kafka redelivers the message, and `seen` ignores the
   second copy. Saving first could skip an event.
4. Every 50 messages, call `GET {API_URL}/accounts/{id}/balance` for each account it knows, and print
   `RECONCILE OK` or `RECONCILE DRIFT {...}`.

Example: the relay crashes and sends the S1 deposit event twice.

| Step | Event | `apply()` | Shadow S1 |
|---|---|---|---|
| 1 | batch `7f3c` (+100 S1) | applied | 100 |
| 2 | batch `7f3c` again | ignored (already in `seen`) | 100 |
| 50th message | core says S1 = 100 | n/a | `RECONCILE OK` |

Had the relay **lost** the event instead, the core would say 100 and the shadow 0, giving
`RECONCILE DRIFT {'S1': Decimal('100')}`.

Known limits (together they mean `RECONCILE DRIFT` is **not yet a trustworthy alert**: it can fire with nothing wrong):

| Problem | Effect | Fix |
|---|---|---|
| Balances live only in memory | After a restart it carries on from its saved offset with empty balances, so every check reports drift | Store balances and `seen` in a database, updated in the same transaction as the offset, or rebuild from the start of the topic on startup |
| Compares against a moving target | The core's live balance is ahead of the shadow copy, so under load it reports drift that isn't real | Compare as of the last applied `batch_id`, or retry before alerting |
| Ignores currency | Balances are per account only, mixing SGD and USD, while the balance endpoint returns SGD only | Key balances by `(account, asset)` and pass `asset` to the balance call |
| `seen` grows forever | About 10M entries a day at target load | Store it with expiry, or keep a window matching Kafka's 7-day retention |
| One HTTP call per account per check | With thousands of accounts the consumer falls behind | A bulk balances endpoint, or checking a sample of accounts |
| Kafka errors are silently ignored | A broken consumer looks idle | Log errors; alert on `kafka_consumergroup_lag` in production |

### Why an outbox?

Writing to Postgres and then to Kafka separately risks saving the payment but never publishing it, if the process dies
between the two writes. Putting the event in the same database transaction removes that gap. The relay only has to move
rows, and duplicate messages are handled by consumers deduping on `batch_id`.

## Data schema

Four Postgres tables, defined in [migrations/001_init.sql](migrations/001_init.sql). Three hold the ledger; the fourth
(`outbox`) is a queue of events waiting to be published.

```mermaid
erDiagram
    ACCOUNTS ||--o{ POSTINGS : "has"
    POSTING_BATCHES ||--|{ POSTINGS : "contains"
    POSTING_BATCHES ||..|| OUTBOX : "event (batch_id in payload, no FK)"

    ACCOUNTS {
        text id PK
        text product_id "savings | current | internal"
        text status "open | closed"
        timestamptz created_at
    }
    POSTING_BATCHES {
        uuid id PK
        text client_batch_id UK "idempotency key"
        jsonb metadata
        timestamptz created_at
    }
    POSTINGS {
        bigserial id PK
        uuid batch_id FK
        text account_id FK
        numeric amount "20,4 and > 0"
        text direction "credit | debit"
        text asset "default SGD"
    }
    OUTBOX {
        bigserial id PK
        text topic
        text key
        jsonb payload
        timestamptz created_at
        timestamptz published_at "NULL = not yet sent"
    }
```

### Tables

**`accounts`**: one row per account.
| Column | Type | Notes |
|---|---|---|
| `id` | `text` PK | Chosen by the client (e.g. `S1`), not generated |
| `product_id` | `text` | Selects the contract in `contracts.REGISTRY`. Checked by the api, not by a DB constraint |
| `status` | `text` | `open` or `closed` (CHECK). Postings to a closed account are rejected |
| `created_at` | `timestamptz` | |

Seeded with three internal accounts: `INTERNAL_SETTLEMENT` (money entering or leaving the bank),
`INTERNAL_INTEREST_EXPENSE` and `INTERNAL_FEE_INCOME`.

**`posting_batches`**: one row per accepted money movement (a "transaction" in banking terms).
| Column | Type | Notes |
|---|---|---|
| `id` | `uuid` PK | Generated by Postgres; returned to the client as `batch_id` |
| `client_batch_id` | `text` UNIQUE | Idempotency key. The UNIQUE constraint is a last-resort backstop; the api's lock-and-check normally catches duplicates first |
| `metadata` | `jsonb` | Free-form, e.g. `{"type": "interest_accrual"}` |
| `created_at` | `timestamptz` | |

**`postings`**: the ledger lines. Each batch has two or more, and they must balance.
| Column | Type | Notes |
|---|---|---|
| `id` | `bigserial` PK | Insertion order |
| `batch_id` | `uuid` FK → `posting_batches` | |
| `account_id` | `text` FK → `accounts` | |
| `amount` | `numeric(20,4)` | Always positive (CHECK); the sign comes from `direction` |
| `direction` | `text` | `credit` or `debit` (CHECK) |
| `asset` | `text` | Currency, default `SGD` |

Index: `(account_id, asset)`, used by the balance query. Rows are **append-only**: no code path updates or deletes them.
A correction is a new, reversing batch.

**`outbox`**: events written in the same transaction as the postings, read by the relay.
| Column | Type | Notes |
|---|---|---|
| `id` | `bigserial` PK | Relay reads in this order |
| `topic` | `text` | Always `ledger.postings.v1` today |
| `key` | `text` | Kafka message key: the first account ID in sorted order |
| `payload` | `jsonb` | The event (see below) |
| `created_at` | `timestamptz` | Age of unpublished rows = outbox lag |
| `published_at` | `timestamptz` | `NULL` until Kafka confirms delivery |

Partial index on `id WHERE published_at IS NULL`, so the relay's poll stays fast however large the table grows.

### Balance convention

`balance = SUM(credits) − SUM(debits)` per account and asset, computed on read (there is no balance column).
Customer deposits are a liability of the bank, so a customer's money shows as a **positive** balance. The internal
accounts on the other side of those deposits go **negative**, and across the whole ledger every asset sums to zero.

### Worked example: deposit 100 SGD into `S1`

Request: `client_batch_id = "dep-1"`, debit `INTERNAL_SETTLEMENT` 100, credit `S1` 100.

`posting_batches`
| id | client_batch_id | metadata |
|---|---|---|
| `7f3c…` | `dep-1` | `{}` |

`postings`
| id | batch_id | account_id | amount | direction | asset |
|---|---|---|---|---|---|
| 1 | `7f3c…` | INTERNAL_SETTLEMENT | 100.0000 | debit | SGD |
| 2 | `7f3c…` | S1 | 100.0000 | credit | SGD |

`outbox`
| id | topic | key | published_at |
|---|---|---|---|
| 1 | ledger.postings.v1 | INTERNAL_SETTLEMENT | `NULL` → set by relay |

Resulting balances: `S1 = +100`, `INTERNAL_SETTLEMENT = −100`, total = 0.

### Kafka event (`ledger.postings.v1`)

The outbox `payload` is published as-is:

```json
{
  "batch_id": "7f3c…",
  "client_batch_id": "dep-1",
  "postings": [
    {"account_id": "INTERNAL_SETTLEMENT", "amount": "100", "direction": "debit", "asset": "SGD"},
    {"account_id": "S1", "amount": "100", "direction": "credit", "asset": "SGD"}
  ]
}
```

Amounts are strings so consumers never parse them as floats. Delivery is at-least-once, so consumers must dedupe on
`batch_id`.

**Topic configuration.** The topic is created explicitly by the `redpanda-init` service in
[docker-compose.yml](docker-compose.yml), rather than relying on broker auto-create:

| Setting | Local | Production target |
|---|---|---|
| Topics | 1 (`ledger.postings.v1`) | same |
| Partitions | 6 | sized from load test (≥ max consumer replicas) |
| Replication factor | 1 (single broker) | 3, with `min.insync.replicas=2` and `acks=all` |
| Consumer groups | `reconcile` | one per downstream system |

Production manifests (Strimzi: 3-zone cluster, TLS, per-service SCRAM users and ACLs) are in
[deploy/kafka/](deploy/kafka/README.md), which also explains how each number was chosen.

The message key is the first account ID in sorted order, so events for one batch stay together on one partition, but
there is **no per-account ordering** across batches. reconcile doesn't need order (sums commute), but a consumer that
does must not assume it.

The relay waits for a delivery report on every message and only marks outbox rows published when all of them are
acknowledged. On failure it rolls back, backs off (up to 30 s), and retries.

### What the database does *not* enforce

These rules are enforced only in application code, and are candidates for hardening:
- **Batches balance** (debits = credits): checked in `PostingBatch.validate()`; a direct SQL insert could break it.
- **Append-only postings:** no trigger or role permission prevents `UPDATE`/`DELETE` yet (see
  [docs/architecture.md](docs/architecture.md)).
- **Valid `product_id`:** no lookup table or CHECK; the api checks it against `REGISTRY`.
- **Amount precision:** values with more than 4 decimal places are silently rounded on insert.

## Tech stack

| Layer | Technology |
|---|---|
| Language | Python 3.11+ (Docker image: 3.12-slim) |
| API | FastAPI, Uvicorn, Pydantic v2 |
| Database | PostgreSQL 16 via psycopg 3 (raw SQL, no ORM) |
| Messaging | Kafka API via confluent-kafka; Redpanda locally |
| Observability | prometheus-client (`/metrics`) |
| Local runtime | Docker, Docker Compose, Make |
| Deployment | Kubernetes manifests (`deploy/k8s/`) |
| Dev tooling | pytest, ruff, httpx |
| Planned | Terraform (EKS/GKE), Prometheus alerting, managed Postgres (RDS / Cloud SQL) |

## Run
```bash
make up                      # postgres, redpanda, api, relay, reconcile
curl -XPOST localhost:8000/accounts -H 'content-type: application/json' -d '{"id":"S1","product_id":"savings"}'
make chaos                   # 200 concurrent duplicate postings -> exactly one applied
make test                    # domain/contract/shadow-ledger unit tests (no infra needed)
make load                    # 120 batches/s for 60 s: latency, outbox lag, event size, Kafka projection
```

Load-test results and capacity estimates are recorded in [docs/architecture.md](docs/architecture.md#capacity).

## Design decisions
| Decision | Why | Trade-off |
|---|---|---|
| Idempotency key per batch, enforced under account row locks + UNIQUE backstop | Retries and duplicate delivery are the normal case in payments | Lock contention on hot accounts |
| Locks taken in sorted account order | Prevents deadlocks between crossing batches | Serializes per-account throughput |
| Transactional outbox instead of dual-write | No "committed but never published" gap | At-least-once → consumers must dedupe |
| Append-only postings, balance = SUM | Auditability, simple invariants | O(n) balance; see friction log for fix (balance snapshots) |
| Scheduled hooks return deterministic `client_batch_id`s | Re-running EOD is a no-op | IDs must encode account + period precisely |
| `Decimal` + half-even rounding, `numeric(20,4)` | No float money | Rounding policy is a product decision to confirm with client |

## JD mapping
| JD asks for | Where |
|---|---|
| Python/Go, ambiguity | `src/vaultlite/`, `contracts/` |
| Kafka, Postgres, K8s | `relay.py`, `migrations/`, `deploy/k8s/` |
| Debug distributed systems | `docs/runbooks/`, `chaos/` |
| HA/DR/capacity/security | `docs/architecture.md` |
| Client delivery, presales | `docs/client-brief.md`, `docs/delivery-plan.md`, `docs/demo-script.md` |
| Feedback to product | `docs/friction-log.md` |

## Roadmap (do in this order)
1. Run it; make `pytest` and `make chaos` green.
2. Add balance snapshots (fix O(n) balance) + benchmark before/after.
3. Deploy to EKS/GKE with Terraform; add Prometheus alerts (outbox lag, consumer lag, 409 rate).
4. Run each runbook scenario for real and fill in observed timings.
5. Fill in `docs/architecture.md` RPO/RTO with measured numbers.
