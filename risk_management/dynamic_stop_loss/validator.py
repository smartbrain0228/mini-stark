from __future__ import annotations

import math

from strategy.models import PositionSide

from .metrics import PositionMetrics


class InvalidPositionMetrics(ValueError):
    """Levée lorsque les métriques d'une position sont invalides."""


class PositionMetricsValidator:
    """
    Valide les métriques utilisées par le Stop Loss dynamique.

    Cette classe ne calcule rien.
    Elle vérifie uniquement que les données sont cohérentes.
    """

    @classmethod
    def validate(
        cls,
        metrics: PositionMetrics,
        side: PositionSide,
    ) -> None:
        cls._positive(metrics.entry_price, "entry_price")
        cls._positive(metrics.current_price, "current_price")
        cls._positive(metrics.current_stop_loss, "current_stop_loss")
        cls._positive(metrics.quantity, "quantity")
        cls._positive(metrics.initial_risk_per_unit, "initial_risk_per_unit")

        cls._finite(metrics.profit_usdt, "profit_usdt")
        cls._finite(metrics.profit_percent, "profit_percent")
        cls._finite(metrics.price_move, "price_move")
        cls._finite(metrics.current_reward_per_unit, "current_reward_per_unit")
        cls._finite(metrics.current_rr, "current_rr")

        cls._validate_stop_loss(metrics, side)

    @staticmethod
    def _positive(value: float, name: str) -> None:
        if not math.isfinite(value):
            raise InvalidPositionMetrics(f"{name} must be finite.")

        if value <= 0:
            raise InvalidPositionMetrics(f"{name} must be greater than zero.")

    @staticmethod
    def _finite(value: float, name: str) -> None:
        if not math.isfinite(value):
            raise InvalidPositionMetrics(f"{name} must be finite.")

    @staticmethod
    def _validate_stop_loss(
        metrics: PositionMetrics,
        side: PositionSide,
    ) -> None:

        if side is PositionSide.LONG:
            if metrics.current_stop_loss >= metrics.current_price:
                raise InvalidPositionMetrics(
                    "For a LONG position, stop loss must be below current price."
                )

        elif side is PositionSide.SHORT:
            if metrics.current_stop_loss <= metrics.current_price:
                raise InvalidPositionMetrics(
                    "For a SHORT position, stop loss must be above current price."
                )