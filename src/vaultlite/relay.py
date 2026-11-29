"""Outbox relay: DB -> Kafka. At-least-once; consumers dedupe on batch_id."""
import json
import time

from confluent_kafka import KafkaError, Producer

from . import config, db


class DeliveryFailed(RuntimeError):
    """At least one message in the batch was not confirmed by Kafka."""


PRODUCER_SETTINGS = {
    "enable.idempotence": True,   # no duplicates from the producer's own retries
    "acks": "all",                # wait for min.insync.replicas (2 in production)
    "compression.type": "zstd",
    "linger.ms": 5,               # small batching window; keeps latency low at 120 postings/s
    # Give up on a message before publish() stops waiting, so every message has a final delivery
    # report when flush() returns and none is left in flight to be sent again on the next attempt.
    "message.timeout.ms": 10000,
}
FLUSH_TIMEOUT_S = 15


def make_producer() -> Producer:
    return Producer({**config.kafka_client_config(), **PRODUCER_SETTINGS})


def publish(producer: Producer, rows: list[dict], timeout_s: float = FLUSH_TIMEOUT_S) -> None:
    """Produce rows and wait for every delivery report. Raises DeliveryFailed unless all were acked.

    flush() alone is not enough: it returns the number of messages still queued, and a message
    that *failed* delivery also leaves the queue. Only the delivery callback reports the error.
    """
    errors: list[KafkaError] = []

    def on_delivery(err: KafkaError | None, _msg) -> None:
        if err is not None:
            errors.append(err)

    for r in rows:
        producer.produce(r["topic"], key=r["key"], value=json.dumps(r["payload"]), on_delivery=on_delivery)
    remaining = producer.flush(timeout_s)
    if remaining > 0:
        raise DeliveryFailed(f"{remaining} message(s) still unacknowledged after {timeout_s}s")
    if errors:
        raise DeliveryFailed(f"{len(errors)} message(s) failed delivery; first error: {errors[0]}")


def prune_outbox(conn, retention_s: float, batch_size: int = 5000, max_batches: int = 20) -> int:
    """Delete *published* outbox rows older than retention_s. Unpublished rows are never touched.

    Runs in small batches, each its own short transaction (the connection is autocommit), so it never holds
    locks for long. SKIP LOCKED lets several relay replicas prune at once without blocking each other.
    At most batch_size * max_batches rows per call; anything left is picked up on the next call.
    """
    total = 0
    for _ in range(max_batches):
        cur = conn.execute(
            """DELETE FROM outbox WHERE id IN (
                 SELECT id FROM outbox
                 WHERE published_at IS NOT NULL AND published_at < now() - make_interval(secs => %s)
                 LIMIT %s FOR UPDATE SKIP LOCKED)""",
            (retention_s, batch_size),
        )
        total += cur.rowcount
        if cur.rowcount < batch_size:
            break
    return total


def run(poll_s: float = 0.5, limit: int = 100, max_backoff_s: float = 30) -> None:
    producer = make_producer()
    conn = db.connect()
    backoff = poll_s
    last_prune = 0.0
    while True:
        try:
            with conn.transaction():
                rows = conn.execute(
                    """SELECT id, topic, key, payload FROM outbox WHERE published_at IS NULL
                       ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED""", (limit,)).fetchall()
                if rows:
                    publish(producer, rows)  # raises -> transaction rolls back -> rows stay unpublished
                    conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)",
                                 ([r["id"] for r in rows],))
        except DeliveryFailed as e:
            # Some messages may have reached Kafka; they will be re-sent (at-least-once, consumers dedupe).
            print(f"RELAY delivery failed, retrying in {backoff:.1f}s: {e}", flush=True)
            time.sleep(backoff)
            backoff = min(backoff * 2, max_backoff_s)
            continue
        backoff = poll_s
        if time.monotonic() - last_prune >= config.OUTBOX_PRUNE_EVERY_S:
            deleted = prune_outbox(conn, config.OUTBOX_RETENTION_S)
            if deleted:
                print(f"RELAY pruned {deleted} published outbox row(s)", flush=True)
            last_prune = time.monotonic()
        if not rows:
            time.sleep(poll_s)


if __name__ == "__main__":
    run()
