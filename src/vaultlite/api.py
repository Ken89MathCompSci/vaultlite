from __future__ import annotations

from decimal import Decimal

from fastapi import FastAPI, HTTPException
from prometheus_client import Counter, make_asgi_app
from pydantic import BaseModel

from . import db
from .contracts import REGISTRY
from .domain import Direction, Posting, PostingBatch, PostingError
from .ledger import RejectedByContract, balance_of, post_batch

app = FastAPI(title="vaultlite")
app.mount("/metrics", make_asgi_app())
POSTINGS = Counter("vaultlite_batches_total", "Posting batches", ["outcome"])


class AccountIn(BaseModel):
    id: str
    product_id: str


class PostingIn(BaseModel):
    account_id: str
    amount: Decimal
    direction: Direction
    asset: str = "SGD"


class BatchIn(BaseModel):
    client_batch_id: str
    postings: list[PostingIn]
    metadata: dict = {}


@app.get("/healthz")
def healthz():
    return {"ok": True}


@app.get("/readyz")
def readyz():
    with db.connect() as c:
        c.execute("SELECT 1")
    return {"ok": True}


@app.post("/accounts", status_code=201)
def create_account(a: AccountIn):
    if a.product_id not in REGISTRY:
        raise HTTPException(400, "unknown product")
    with db.connect() as c:
        c.execute("INSERT INTO accounts (id, product_id) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                  (a.id, a.product_id))
    return a


@app.post("/postings")
def post(b: BatchIn):
    batch = PostingBatch(b.client_batch_id, tuple(Posting(**p.model_dump()) for p in b.postings), b.metadata)
    try:
        with db.connect() as c:
            res = post_batch(c, batch)
    except PostingError as e:
        POSTINGS.labels("invalid").inc()
        raise HTTPException(422, str(e))
    except RejectedByContract as e:
        POSTINGS.labels("rejected").inc()
        raise HTTPException(409, str(e))
    POSTINGS.labels("duplicate" if res["duplicate"] else "ok").inc()
    return res


@app.get("/accounts/{account_id}/balance")
def balance(account_id: str):
    with db.connect() as c:
        return {"account_id": account_id, "balance": str(balance_of(c, account_id))}
