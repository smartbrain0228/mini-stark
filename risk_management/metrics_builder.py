from __future__ import annotations

from decimal import Decimal

from strategy.models import (
    Bias,
    BosEvent,
    MssEvent,
    PositionSide,
    SweepEvent,
    Trade,
    TradeSide,
)

from risk_management.dynamic_stop_loss.metrics import (
    PositionMetrics,
)

from risk_management.take_profit.metrics import (
    TakeProfitMetrics,
)


class RiskMetricsBuilder:
    """
    Construit les métriques utilisées
    par le Risk Manager.

    Cette classe ne contient
    aucune logique de décision.

    Elle prépare uniquement
    les données attendues par
    les moteurs.
    """

    #==========================================================
    # Conversion
    #==========================================================

    @staticmethod
    def _to_float(
        value: Decimal,
    ) -> float:
        """
        Convertit un Decimal
        en float.
        """

        return float(value)

    @staticmethod
    def _price(
        value: Decimal,
    ) -> float:
        """
        Convertit un prix Decimal
        en float.
        """

        return float(value)

    #=========================================================
    # Calculs
    #=========================================================

    @staticmethod
    def _price_move(
        *,
        trade: Trade,
        current_price: float,
    ) -> float:
        """
        Retourne le mouvement du prix
        depuis l'entrée.
        """

        entry_price = RiskMetricsBuilder._price(
            trade.entry_price,
        )

        if trade.side == TradeSide.BUY:

            return (
                current_price
                - entry_price
            )

        return (
            entry_price
            - current_price
        )

    @staticmethod
    def _initial_risk_per_unit(
        trade: Trade,
    ) -> float:
        """
        Retourne le risque initial
        par unité.
        """

        entry_price = RiskMetricsBuilder._price(
            trade.entry_price,
        )

        initial_stop_loss = (
            RiskMetricsBuilder._price(
                trade.initial_stop_loss,
            )
        )

        return abs(
            entry_price
            - initial_stop_loss
        )

    @staticmethod
    def _current_reward_per_unit(
        *,
        trade: Trade,
        current_price: float,
    ) -> float:
        """
        Retourne le gain actuel
        par unité.
        """

        return RiskMetricsBuilder._price_move(
            trade=trade,
            current_price=current_price,
        )

    @staticmethod
    def _current_rr(
        *,
        trade: Trade,
        current_price: float,
    ) -> float:
        """
        Retourne le RR actuel.
        """

        risk = (
            RiskMetricsBuilder
            ._initial_risk_per_unit(
                trade,
            )
        )

        if risk <= 0:

            return 0.0

        reward = (
            RiskMetricsBuilder
            ._current_reward_per_unit(
                trade=trade,
                current_price=current_price,
            )
        )

        return reward / risk
    
    """
    Convertit le sens
    d'une position
    en biais de marché.

    Utilisé par les moteurs
    de Risk Management.
    """

    @staticmethod
    def _to_bias(
        side: TradeSide,
    ) -> Bias:
        """
        Convertit un TradeSide
        en Bias.
        """

        if side == TradeSide.BUY:

            return Bias.BULLISH

        return Bias.BEARISH

    @staticmethod
    def to_position_side(
        side: TradeSide,
    ) -> PositionSide:
        """
        Convertit le sens d'un Trade
        vers le type utilisé par le
        moteur Dynamic Stop Loss.
        """

        if side == TradeSide.BUY:
            return PositionSide.LONG

        if side == TradeSide.SELL:
            return PositionSide.SHORT

        raise ValueError(
            f"Unsupported trade side: {side}"
        )
    #=========================================================
    # Construction des métriques
    #=========================================================

    @staticmethod
    def build_position_metrics(
        *,
        trade: Trade,
        current_price: float,
    ) -> PositionMetrics:
        """
        Construit les métriques
        du Stop Loss Dynamique.
        """
        entry_price = RiskMetricsBuilder._price(
            trade.entry_price,
        )

        quantity = RiskMetricsBuilder._to_float(
            trade.quantity,
        )

        price_move = (
            RiskMetricsBuilder._price_move(
                trade=trade,
                current_price=current_price,
            )
        )

        profit_usdt = (
            price_move * quantity
        )

        if entry_price == 0:
            profit_percent = 0.0
        else:
            profit_percent = (
                (
                    price_move / entry_price
                )
                * 100
            )

        initial_risk = (
            RiskMetricsBuilder
            ._initial_risk_per_unit(
                trade,
            )
        )

        current_reward = (
            RiskMetricsBuilder
            ._current_reward_per_unit(
                trade=trade,
                current_price=current_price,
            )
        )

        current_rr = (
            RiskMetricsBuilder
            ._current_rr(
                trade=trade,
                current_price=current_price,
            )
        )

        return PositionMetrics(
            entry_price=entry_price,
            current_price=current_price,
            current_stop_loss=RiskMetricsBuilder._price(
                trade.stop_loss,
            ),
            quantity=quantity,
            profit_usdt=profit_usdt,
            profit_percent=profit_percent,
            price_move=price_move,
            initial_risk_per_unit=initial_risk,
            current_reward_per_unit=current_reward,
            current_rr=current_rr,
        )
        

    @staticmethod
    def build_take_profit_metrics(
        *,
        trade: Trade,
        current_price: float,
        atr: float,
        volatility: float,
        bos: BosEvent | None,
        mss: MssEvent | None,
        liquidity: SweepEvent | None,
        target_price: float | None,
    ) -> TakeProfitMetrics:
        """
        Construit les métriques
        du Take Profit Dynamique.
        """

        

        return TakeProfitMetrics(
            side = RiskMetricsBuilder._to_bias(trade.side),
            entry_price=RiskMetricsBuilder._price(
                trade.entry_price,
            ),
            current_price=current_price,
            current_take_profit=RiskMetricsBuilder._price(
                trade.take_profit,
            ),
            timeframe_profile=trade.timeframe_profile,
            bos=bos,
            mss=mss,
            liquidity=liquidity,
            target_price=target_price,
            atr=atr,
            volatility=volatility,
        )
        