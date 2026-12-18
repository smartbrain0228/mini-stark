from __future__ import annotations

from strategy.models import PositionSide

from .config import BreakEvenConfig
from .metrics import PositionMetrics
from .results import StopLossUpdate


class BreakEvenEngine:
    """
    Première étape du Stop Loss dynamique.

    Détermine si une position doit être déplacée
    au Break Even.
    """

    @staticmethod
    def evaluate(
        metrics: PositionMetrics,
        side: PositionSide,
        config: BreakEvenConfig,
    ) -> StopLossUpdate:
        """
        Évalue le Break Even.
        """

        if not config.enabled:
            return StopLossUpdate(
                updated=False,
                stop_loss=None,
            )

        if metrics.current_rr < config.trigger_rr:
            return StopLossUpdate(
                updated=False,
                stop_loss=None,
            )

        if side is PositionSide.LONG:
            new_stop_loss = (
                metrics.entry_price +
                config.fees_buffer
            )

        elif side is PositionSide.SHORT:
            new_stop_loss = (
                metrics.entry_price -
                config.fees_buffer
            )

        else:
            raise ValueError(
                f"Unsupported position side: {side}"
            )

        return StopLossUpdate(
            updated=True,
            stop_loss=new_stop_loss,
        )