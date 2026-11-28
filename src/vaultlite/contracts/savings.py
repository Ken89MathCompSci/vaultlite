from __future__ import annotations

from datetime import date
from decimal import ROUND_HALF_EVEN, Decimal

from ..domain import Direction, Posting, PostingBatch
from .base import Contract, Rejection


class SavingsContract(Contract):
    product_id = "savings"

    def __init__(self, annual_rate: str):
        self.annual_rate = Decimal(annual_rate)

    def pre_posting_hook(self, account_id, balance, batch):
        if balance + batch.net_effect(account_id) < 0:
            return Rejection("savings account cannot go negative")
        return None

    def scheduled_hook(self, account_id, balance, event, on: date):
        if event != "ACCRUE_INTEREST" or balance <= 0:
            return []
        interest = (balance * self.annual_rate / Decimal(365)).quantize(
            Decimal("0.0001"), rounding=ROUND_HALF_EVEN
        )
        if interest <= 0:
            return []
        return [
            PostingBatch(
                client_batch_id=f"accrue:{account_id}:{on.isoformat()}",  # deterministic -> idempotent
                postings=(
                    Posting("INTERNAL_INTEREST_EXPENSE", interest, Direction.DEBIT),
                    Posting(account_id, interest, Direction.CREDIT),
                ),
                metadata={"type": "interest_accrual", "date": on.isoformat()},
            )
        ]
