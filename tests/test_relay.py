import pytest

from vaultlite.relay import DeliveryFailed, publish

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
