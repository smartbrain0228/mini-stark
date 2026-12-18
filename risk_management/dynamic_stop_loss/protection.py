from __future__ import annotations

from strategy.models import PositionSide

from .config import ProtectionConfig
from .metrics import PositionMetrics
from .results import StopLossUpdate


class ProtectionEngine:
    """
    Deuxième étape du Stop Loss dynamique.

    Protège progressivement les gains après
    l'activation du Break Even.
    """

    @staticmethod
    def evaluate(
        metrics: PositionMetrics,
        side: PositionSide,
        config: ProtectionConfig,
    ) -> StopLossUpdate:
        """
        Évalue si le Stop Loss doit être avancé.
        """

        if not config.enabled:
            return StopLossUpdate(
                updated=False,
                stop_loss=None,
            )

        if metrics.current_rr < config.minimum_rr:
            return StopLossUpdate(
                updated=False,
                stop_loss=None,
            )

        protected_reward = (
            metrics.current_reward_per_unit
            * config.lock_percentage
        )

        if side is PositionSide.LONG:
            new_stop_loss = (
                metrics.entry_price +
                protected_reward
            )

            if new_stop_loss <= metrics.current_stop_loss:
                return StopLossUpdate(
                    updated=False,
                    stop_loss=None,
                )

        elif side is PositionSide.SHORT:
            new_stop_loss = (
                metrics.entry_price -
                protected_reward
            )

            if new_stop_loss >= metrics.current_stop_loss:
                return StopLossUpdate(
                    updated=False,
                    stop_loss=None,
                )

        else:
            raise ValueError(
                f"Unsupported position side: {side}"
            )

        return StopLossUpdate(
            updated=True,
            stop_loss=new_stop_loss,
        )