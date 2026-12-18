"""
take_profit/results.py

Résultat produit par le moteur
de Take Profit Dynamique.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum, auto


class TakeProfitAction(Enum):
    """Actions possibles."""

    HOLD = auto()
    UPDATE_TP = auto()
    CLOSE_POSITION = auto()


class TakeProfitReason(Enum):
    """Raison de la décision."""

    NONE = auto()

    BOS = auto()

    MSS = auto()

    LIQUIDITY = auto()

    ATR = auto()


@dataclass(slots=True, frozen=True)
class TakeProfitResult:
    """
    Résultat retourné par le moteur
    de Take Profit Dynamique.
    """

    action: TakeProfitAction

    reason: TakeProfitReason

    new_take_profit: float | None = None