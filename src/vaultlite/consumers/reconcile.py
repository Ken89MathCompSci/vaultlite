"""Downstream 'client system' simulator: shadow ledger + drift detection against the core."""
from __future__ import annotations

import json
import urllib.request
from collections import defaultdict
from decimal import Decimal

from .. import config


class ShadowLedger:
    def __init__(self) -> None:
        self.balances: dict[str, Decimal] = defaultdict(Decimal)
        self.seen: set[str] = set()

    def apply(self, event: dict) -> bool:
        """Idempotent on batch_id. Returns False if duplicate."""
        if event["batch_id"] in self.seen:
            return False
        for p in event["postings"]:
            amt = Decimal(p["amount"])
            self.balances[p["account_id"]] += amt if p["direction"] == "credit" else -amt
        self.seen.add(event["batch_id"])
        return True

    def drift(self, core_balances: dict[str, Decimal]) -> dict[str, Decimal]:
        accts = set(core_balances) | set(self.balances)
        return {a: core_balances.get(a, Decimal(0)) - self.balances.get(a, Decimal(0))
                for a in accts if core_balances.get(a, Decimal(0)) != self.balances.get(a, Decimal(0))}


def run(api: str = "http://api:8000") -> None:
    from confluent_kafka import Consumer

    c = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": "reconcile",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    c.subscribe([config.POSTINGS_TOPIC])
    shadow, n = ShadowLedger(), 0
    while True:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        shadow.apply(json.loads(msg.value()))
        c.commit(msg)                      # commit after apply: crash => replay => deduped
        n += 1
        if n % 50 == 0:
            core = {}
            for a in list(shadow.balances):
                with urllib.request.urlopen(f"{api}/accounts/{a}/balance") as r:
                    core[a] = Decimal(json.load(r)["balance"])
            d = shadow.drift(core)
            print("RECONCILE", "OK" if not d else f"DRIFT {d}", flush=True)


if __name__ == "__main__":
    run()
