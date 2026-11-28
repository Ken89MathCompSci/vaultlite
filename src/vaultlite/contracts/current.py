from __future__ import annotations

from datetime import date
from decimal import Decimal

from ..domain import Direction, Posting, PostingBatch
from .base import Contract, Rejection


class CurrentAccountContract(Contract):
    product_id = "current"

    def __init__(self, overdraft_limit: str, monthly_fee: str):
        self.overdraft_limit = Decimal(overdraft_limit)
        self.monthly_fee = Decimal(monthly_fee)

    def pre_posting_hook(self, account_id, balance, batch):
        if balance + batch.net_effect(account_id) < -self.overdraft_limit:
            return Rejection(f"exceeds overdraft limit {self.overdraft_limit}")
        return None

    def scheduled_hook(self, account_id, balance, event, on: date):
        if event != "MONTHLY_FEE":
            return []
        return [
            PostingBatch(
                client_batch_id=f"fee:{account_id}:{on:%Y-%m}",
                postings=(
                    Posting(account_id, self.monthly_fee, Direction.DEBIT),
                    Posting("INTERNAL_FEE_INCOME", self.monthly_fee, Direction.CREDIT),
                ),
                metadata={"type": "monthly_fee"},
            )
        ]
