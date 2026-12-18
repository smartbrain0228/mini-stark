"""
take_profit/dynamic_take_profit.py

Moteur du Take Profit Dynamique.

Le moteur combine :

- Smart Money Concepts (SMC)
- ATR
- TimeframeProfile

afin de décider de :

- conserver la position ;
- déplacer le Take Profit ;
- fermer la position.
"""

from __future__ import annotations

from risk_management.volatility import (
    volatility_multiplier,
)
from strategy.models import Bias
from risk_management.take_profit.metrics import TakeProfitMetrics
from risk_management.take_profit.results import (
    TakeProfitAction,
    TakeProfitReason,
    TakeProfitResult,
)
from risk_management.take_profit.validator import validate


class DynamicTakeProfitEngine:
    """
    Orchestrateur du Take Profit Dynamique.
    """

    @staticmethod
    def evaluate(
        metrics: TakeProfitMetrics,
    ) -> TakeProfitResult:
        """
        Analyse une position ouverte et retourne
        la décision du moteur de Take Profit
        Dynamique.
        """

        # Étape 1
        result = DynamicTakeProfitEngine._check_liquidity(
            metrics,
        )

        if result is not None:
            validate(result)
            return result

        # Étape 2
        result = DynamicTakeProfitEngine._check_mss(
            metrics,
        )

        if result is not None:
            validate(result)
            return result

        # Étape 3
        result = DynamicTakeProfitEngine._check_bos(
            metrics,
        )

        if result is not None:
            validate(result)
            return result

        # Étape 4
        result = DynamicTakeProfitEngine._hold()

        validate(result)

        return result

    @staticmethod
    def _check_liquidity(
        metrics: TakeProfitMetrics,
    ) -> TakeProfitResult | None:
        """
        Décision basée sur la liquidité.

        Si aucune liquidité n'est détectée,
        le moteur poursuit son analyse.

        Si une liquidité est atteinte,
        la position est clôturée.
        """

        if metrics.liquidity is None:
            return None

        return TakeProfitResult(
            action=TakeProfitAction.CLOSE_POSITION,
            reason=TakeProfitReason.LIQUIDITY,
            new_take_profit=None,
        )

    @staticmethod
    def _check_mss(
        metrics: TakeProfitMetrics,
    ) -> TakeProfitResult | None:
        """
        Décision basée sur le Market Structure
        Shift (MSS).

        Si aucun MSS n'est détecté,
        le moteur poursuit son analyse.

        Si un MSS est confirmé,
        la position est clôturée.
        """

        if metrics.mss is None:
            return None

        return TakeProfitResult(
            action=TakeProfitAction.CLOSE_POSITION,
            reason=TakeProfitReason.MSS,
            new_take_profit=None,
        )

    @staticmethod
    def _check_bos(
        metrics: TakeProfitMetrics,
    ) -> TakeProfitResult | None:
        """
        Décision basée sur le BOS.

        Le nouveau Take Profit est calculé
        à partir de la cible SMC,
        de l'ATR et de la volatilité.
        """

        if metrics.bos is None:
            return None

        new_take_profit = (
            DynamicTakeProfitEngine
            ._calculate_new_take_profit(
                metrics,
            )
        )

        if new_take_profit is None:
            return None

        return TakeProfitResult(
            action=TakeProfitAction.UPDATE_TP,
            reason=TakeProfitReason.BOS,
            new_take_profit=new_take_profit,
        )

    @staticmethod
    def _calculate_new_take_profit(
        metrics: TakeProfitMetrics,
    ) -> float | None:
        """
        Calcule un nouveau Take Profit.

        La logique combine :

        - la cible SMC ;
        - l'ATR ;
        - la volatilité.

        Le TP :

        - ne dépasse jamais la cible SMC ;
        - ne recule jamais ;
        - s'adapte à la volatilité du marché.
        """

        # Impossible de déplacer le TP sans cible.
        if metrics.target_price is None:
            return None

        multiplier = volatility_multiplier(
            metrics.volatility,
        )

        buffer = metrics.atr * multiplier

        # ======================================================
        # BUY
        # ======================================================

        if metrics.side == Bias.BULLISH:

            candidate = min(
                metrics.current_price + buffer,
                metrics.target_price,
            )

            # Ne jamais reculer.
            if (
                candidate
                <= metrics.current_take_profit
            ):
                return None

            return candidate

        # ======================================================
        # SELL
        # ======================================================

        if metrics.side == Bias.BEARISH:

            candidate = max(
                metrics.current_price - buffer,
                metrics.target_price,
            )

            # Ne jamais reculer.
            if (
                candidate
                >= metrics.current_take_profit
            ):
                return None

            return candidate

        # ======================================================
        # Cas inattendu
        # ======================================================

        return None

    @staticmethod
    def _hold() -> TakeProfitResult:
        """
        Aucun changement du Take Profit.
        """

        return TakeProfitResult(
            action=TakeProfitAction.HOLD,
            reason=TakeProfitReason.NONE,
            new_take_profit=None,
        )
