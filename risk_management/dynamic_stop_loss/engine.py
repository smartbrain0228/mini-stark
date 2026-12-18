from __future__ import annotations

from strategy.models import PositionSide

from .break_even import BreakEvenEngine
from .config import DynamicStopLossConfig
from .metrics import PositionMetrics
from .protection import ProtectionEngine
from .results import StopLossUpdate
from .validator import PositionMetricsValidator


class DynamicStopLossEngine:
    """
    Orchestrateur du Stop Loss dynamique.
    """

    @staticmethod
    def evaluate(
        metrics: PositionMetrics,
        side: PositionSide,
        config: DynamicStopLossConfig,
    ) -> StopLossUpdate:
        """
        Évalue le Stop Loss dynamique.
        """

        # 1. Validation
        PositionMetricsValidator.validate(
            metrics=metrics,
            side=side,
        )

        # 2. Break Even
        result = BreakEvenEngine.evaluate(
            metrics=metrics,
            side=side,
            config=config.break_even,
        )

        if result.updated:
            return result

        # 3. Protection des gains
        result = ProtectionEngine.evaluate(
            metrics=metrics,
            side=side,
            config=config.protection,
        )

        if result.updated:
            return result

        # 4. Aucun changement
        return StopLossUpdate(
            updated=False,
            stop_loss=None,
        )