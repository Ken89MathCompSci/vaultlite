from datetime import date
from decimal import Decimal as D

import pytest

from vaultlite.consumers.reconcile import ShadowLedger
from vaultlite.contracts import REGISTRY
from vaultlite.domain import Direction as Dir, Posting, PostingBatch, PostingError


def batch(cid, *ps):
    return PostingBatch(cid, tuple(ps))


def test_unbalanced_batch_rejected():
    with pytest.raises(PostingError):
        batch("x", Posting("A", D(10), Dir.DEBIT), Posting("B", D(9), Dir.CREDIT)).validate()


def test_negative_amount_rejected():
    with pytest.raises(PostingError):
        batch("x", Posting("A", D(-1), Dir.DEBIT), Posting("B", D(-1), Dir.CREDIT)).validate()


def test_missing_idempotency_key_rejected():
    with pytest.raises(PostingError):
        batch("", Posting("A", D(1), Dir.DEBIT), Posting("B", D(1), Dir.CREDIT)).validate()


def test_savings_cannot_go_negative():
    b = batch("w", Posting("S1", D(60), Dir.DEBIT), Posting("INTERNAL_SETTLEMENT", D(60), Dir.CREDIT))
    assert REGISTRY["savings"].pre_posting_hook("S1", D(50), b) is not None
    assert REGISTRY["savings"].pre_posting_hook("S1", D(60), b) is None


def test_current_overdraft_limit():
    b = batch("w", Posting("C1", D(600), Dir.DEBIT), Posting("INTERNAL_SETTLEMENT", D(600), Dir.CREDIT))
    assert REGISTRY["current"].pre_posting_hook("C1", D(0), b) is not None   # -600 < -500
    assert REGISTRY["current"].pre_posting_hook("C1", D(100), b) is None     # -500 ok


def test_interest_accrual_is_deterministic_and_balanced():
    on = date(2026, 12, 1)
    (b1,) = REGISTRY["savings"].scheduled_hook("S1", D(10000), "ACCRUE_INTEREST", on)
    (b2,) = REGISTRY["savings"].scheduled_hook("S1", D(10000), "ACCRUE_INTEREST", on)
    b1.validate()
    assert b1.client_batch_id == b2.client_batch_id == "accrue:S1:2026-12-01"
    assert b1.net_effect("S1") == D("0.6849")  # 10000 * 2.5% / 365, half-even to 4dp


def test_shadow_ledger_dedupes_and_detects_drift():
    ev = {"batch_id": "b1", "postings": [
        {"account_id": "A", "amount": "5", "direction": "debit", "asset": "SGD"},
        {"account_id": "B", "amount": "5", "direction": "credit", "asset": "SGD"}]}
    s = ShadowLedger()
    assert s.apply(ev) is True
    assert s.apply(ev) is False          # redelivery is a no-op
    assert s.balances["B"] == D(5)
    assert s.drift({"A": D(-5), "B": D(5)}) == {}
    assert s.drift({"A": D(-5), "B": D(7)}) == {"B": D(2)}
