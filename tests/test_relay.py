import pytest

from vaultlite.relay import DeliveryFailed, prune_outbox, publish

ROWS = [{"topic": "t", "key": "A", "payload": {"batch_id": str(i)}} for i in range(3)]


class FakeProducer:
    """Mimics confluent_kafka.Producer: flush() fires delivery callbacks and returns the count still queued."""

    def __init__(self, fail_indexes=(), stuck=0):
        self.fail_indexes, self.stuck, self.pending = set(fail_indexes), stuck, []

    def produce(self, topic, key, value, on_delivery):
        self.pending.append(on_delivery)

    def flush(self, timeout):
        delivered = self.pending[: len(self.pending) - self.stuck]
        for i, cb in enumerate(delivered):
            cb("BROKER_ERROR" if i in self.fail_indexes else None, None)
        return self.stuck


def test_all_acked_passes():
    publish(FakeProducer(), ROWS)


def test_failed_delivery_raises_even_though_flush_returns_zero():
    with pytest.raises(DeliveryFailed, match="failed delivery"):
        publish(FakeProducer(fail_indexes={1}), ROWS)


def test_unacknowledged_messages_raise():
    with pytest.raises(DeliveryFailed, match="unacknowledged"):
        publish(FakeProducer(stuck=1), ROWS)


class FakeConn:
    """Returns a cursor whose rowcount is the next value from `deletes`, and records the SQL it was given."""

    def __init__(self, deletes):
        self.deletes, self.calls = list(deletes), []

    def execute(self, sql, params):
        self.calls.append((sql, params))
        return type("Cur", (), {"rowcount": self.deletes.pop(0)})()


def test_prune_only_targets_published_rows_past_retention():
    conn = FakeConn([3])
    assert prune_outbox(conn, retention_s=3600, batch_size=10) == 3
    sql, params = conn.calls[0]
    assert "published_at IS NOT NULL" in sql and params == (3600, 10)


def test_prune_keeps_going_while_batches_are_full():
    conn = FakeConn([10, 10, 4])
    assert prune_outbox(conn, retention_s=60, batch_size=10) == 24
    assert len(conn.calls) == 3


def test_prune_is_capped_per_call():
    conn = FakeConn([10] * 5)
    assert prune_outbox(conn, retention_s=60, batch_size=10, max_batches=2) == 20
    assert len(conn.calls) == 2
