from .base import Contract, InternalContract, Rejection
from .current import CurrentAccountContract
from .savings import SavingsContract

REGISTRY: dict[str, Contract] = {
    "internal": InternalContract(),
    "savings": SavingsContract(annual_rate="0.0250"),
    "current": CurrentAccountContract(overdraft_limit="500", monthly_fee="2.00"),
}

__all__ = ["Contract", "Rejection", "REGISTRY"]
