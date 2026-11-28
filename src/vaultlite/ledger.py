from __future__ import annotations

import json
from decimal import Decimal

import psycopg
from psycopg.types.json import Jsonb

from . import config
from .contracts import REGISTRY, Contract
from .domain import PostingBatch, PostingError


class RejectedByContract(Exception):
    pass


def balance_of(conn: psycopg.Connection, account_id: str, asset: str = "SGD") -> Decimal:
    row = conn.execute(
        """SELECT COALESCE(SUM(CASE direction WHEN 'credit' THEN amount ELSE -amount END), 0) AS b
           FROM postings WHERE account_id = %s AND asset = %s""",
        (account_id, asset),
    ).fetchone()
    return row["b"]


def post_batch(
    conn: psycopg.Connection, batch: PostingBatch, contracts: dict[str, Contract] = REGISTRY
) -> dict:
    """Atomically validate, run pre-posting hooks, insert postings + outbox row. Idempotent on client_batch_id."""
    batch.validate()
    ids = sorted({p.account_id for p in batch.postings})
    with conn.transaction():
        # Lock in sorted order: prevents deadlocks, serializes concurrent duplicates.
        accts = conn.execute(
            "SELECT id, product_id, status FROM accounts WHERE id = ANY(%s) ORDER BY id FOR UPDATE",
            (ids,),
        ).fetchall()
        if len(accts) != len(ids):
            raise PostingError(f"unknown account(s): {set(ids) - {a['id'] for a in accts}}")

        existing = conn.execute(
            "SELECT id FROM posting_batches WHERE client_batch_id = %s", (batch.client_batch_id,)
        ).fetchone()
        if existing:
            return {"batch_id": str(existing["id"]), "duplicate": True}

        for a in accts:
            if a["status"] != "open":
                raise PostingError(f"account {a['id']} is {a['status']}")
            rej = contracts[a["product_id"]].pre_posting_hook(
                a["id"], balance_of(conn, a["id"]), batch
            )
            if rej:
                raise RejectedByContract(f"{a['id']}: {rej.reason}")

        row = conn.execute(
            "INSERT INTO posting_batches (client_batch_id, metadata) VALUES (%s, %s) RETURNING id",
            (batch.client_batch_id, Jsonb(batch.metadata)),
        ).fetchone()
        bid = str(row["id"])
        for p in batch.postings:
            conn.execute(
                "INSERT INTO postings (batch_id, account_id, amount, direction, asset) VALUES (%s,%s,%s,%s,%s)",
                (bid, p.account_id, p.amount, p.direction.value, p.asset),
            )
        event = {
            "batch_id": bid,
            "client_batch_id": batch.client_batch_id,
            "postings": [
                {"account_id": p.account_id, "amount": str(p.amount),
                 "direction": p.direction.value, "asset": p.asset}
                for p in batch.postings
            ],
        }
        conn.execute(
            "INSERT INTO outbox (topic, key, payload) VALUES (%s, %s, %s)",
            (config.POSTINGS_TOPIC, ids[0], Jsonb(json.loads(json.dumps(event)))),
        )
        return {"batch_id": bid, "duplicate": False}
