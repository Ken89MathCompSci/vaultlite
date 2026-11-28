"""Outbox relay: DB -> Kafka. At-least-once; consumers dedupe on batch_id."""
import json
import time

from confluent_kafka import KafkaError, Producer

from . import config, db


class DeliveryFailed(RuntimeError):
    """At least one message in the batch was not confirmed by Kafka."""


def publish(producer: Producer, rows: list[dict], timeout_s: float = 10) -> None:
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


def run(poll_s: float = 0.5, limit: int = 100, max_backoff_s: float = 30) -> None:
    producer = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "enable.idempotence": True, "acks": "all"})
    conn = db.connect()
    backoff = poll_s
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
        if not rows:
            time.sleep(poll_s)


if __name__ == "__main__":
    run()
