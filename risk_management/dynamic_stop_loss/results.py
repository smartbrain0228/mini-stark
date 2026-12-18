from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True, frozen=True)
class StopLossUpdate:
    """
    Résultat d'une mise à jour du Stop Loss.
    """

    updated: bool
    stop_loss: float | None