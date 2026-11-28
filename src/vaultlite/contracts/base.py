"""Product 'smart contract' hooks, modelled on Vault's pre-posting / scheduled-event pattern."""
from __future__ import annotations

from abc import ABC
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from ..domain import PostingBatch


@dataclass(frozen=True)
class Rejection:
    reason: str


class Contract(ABC):
    product_id: str

    def pre_posting_hook(
        self, account_id: str, balance: Decimal, batch: PostingBatch
    ) -> Rejection | None:
        """Called inside the posting transaction with account locked. Return Rejection to refuse."""
        return None

    def scheduled_hook(
        self, account_id: str, balance: Decimal, event: str, on: date
    ) -> list[PostingBatch]:
        """Called by a scheduler. MUST return deterministic client_batch_ids so reruns are no-ops."""
        return []


class InternalContract(Contract):
    product_id = "internal"
