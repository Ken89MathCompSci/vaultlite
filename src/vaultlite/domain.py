from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum


class Direction(str, Enum):
    CREDIT = "credit"
    DEBIT = "debit"


class PostingError(ValueError):
    """Malformed or unbalanced posting batch."""


@dataclass(frozen=True)
class Posting:
    account_id: str
    amount: Decimal
    direction: Direction
    asset: str = "SGD"

    def signed(self) -> Decimal:
        return self.amount if self.direction is Direction.CREDIT else -self.amount


@dataclass(frozen=True)
class PostingBatch:
    client_batch_id: str
    postings: tuple[Posting, ...]
    metadata: dict = field(default_factory=dict)

    def validate(self) -> None:
        if not self.client_batch_id:
            raise PostingError("client_batch_id required (idempotency key)")
        if len(self.postings) < 2:
            raise PostingError("batch needs at least two postings")
        totals: dict[str, Decimal] = {}
        for p in self.postings:
            if p.amount <= 0:
                raise PostingError("amounts must be positive")
            totals[p.asset] = totals.get(p.asset, Decimal(0)) + p.signed()
        bad = {a: str(t) for a, t in totals.items() if t != 0}
        if bad:
            raise PostingError(f"batch not balanced per asset: {bad}")

    def net_effect(self, account_id: str, asset: str = "SGD") -> Decimal:
        return sum(
            (p.signed() for p in self.postings if p.account_id == account_id and p.asset == asset),
            Decimal(0),
        )
