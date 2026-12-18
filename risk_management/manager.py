from __future__ import annotations

from risk_management.dynamic_stop_loss.config import (
    DynamicStopLossConfig,
)

from risk_management.dynamic_stop_loss.engine import (
    DynamicStopLossEngine,
)

from risk_management.dynamic_stop_loss.results import (
    StopLossUpdate,
)

from risk_management.metrics_builder import (
    RiskMetricsBuilder,
)

from risk_management.monitor.timeframe_monitor import (
    MonitorType,
)

from risk_management.monitor.websocket_monitor import (
    MonitorEvent,
)

from risk_management.take_profit.engine import (
    DynamicTakeProfitEngine,
)

from risk_management.take_profit.metrics import (
    TakeProfitMetrics,
)

from risk_management.take_profit.results import (
    TakeProfitResult,
)

from storage.slot_configs import (
    SlotConfigRepository,
)

from storage.trades import (
    TradeRepository,
)


class RiskManager:
    """
    Orchestrateur du Risk Management.

    Le RiskManager ne contient aucune logique
    de décision de marché.

    Il orchestre uniquement :

    - la réception des événements du monitor ;
    - la récupération du trade ouvert ;
    - la récupération de la configuration du slot ;
    - la construction des métriques SL ;
    - l'utilisation des métriques TP ;
    - l'appel du moteur Dynamic Stop Loss ;
    - l'appel du moteur Dynamic Take Profit.

    Le Dynamic Stop Loss et le Dynamic Take Profit
    restent totalement indépendants.

    Le monitor fournit l'événement correspondant
    au timeframe demandé par chaque fonction.

    La stratégie n'est pas utilisée par ce manager
    pour surveiller une position ouverte.
    """

    def __init__(
        self,
        *,
        trade_repository: TradeRepository,
        slot_config_repository: SlotConfigRepository,
        dynamic_stop_loss_config: DynamicStopLossConfig,
    ) -> None:

        self._trade_repository = (
            trade_repository
        )

        self._slot_config_repository = (
            slot_config_repository
        )

        self._dynamic_stop_loss = (
            DynamicStopLossEngine()
        )

        self._dynamic_take_profit = (
            DynamicTakeProfitEngine()
        )

        self._dynamic_stop_loss_config = (
            dynamic_stop_loss_config
        )

    # ==========================================================
    # Monitor Event
    # ==========================================================

    async def process_event(
        self,
        *,
        event: MonitorEvent,
        take_profit_metrics: TakeProfitMetrics | None = None,
    ) -> (
        StopLossUpdate
        | TakeProfitResult
        | None
    ):
        """
        Traite un événement provenant
        du WebSocket Monitor.

        Le monitor_type détermine le moteur
        à appeler.

        Aucun calcul de marché n'est effectué ici.
        """

        trade = (
            await self._trade_repository
            .get_open_trade_by_slot(
                slot=event.slot,
            )
        )

        if trade is None:
            return None

        config = (
            await self._slot_config_repository
            .get(
                slot=event.slot,
            )
        )

        if config is None:
            return None

        # ======================================================
        # Dynamic Stop Loss
        # ======================================================

        if (
            event.monitor_type
            is MonitorType.DYNAMIC_STOP_LOSS
        ):
            return await self._process_stop_loss(
                event=event,
                trade=trade,
                config=config,
            )

        # ======================================================
        # Dynamic Take Profit
        # ======================================================

        if (
            event.monitor_type
            is MonitorType.DYNAMIC_TAKE_PROFIT
        ):
            return await self._process_take_profit(
                metrics=take_profit_metrics,
                config=config,
            )

        return None

    # ==========================================================
    # Dynamic Stop Loss
    # ==========================================================

    async def _process_stop_loss(
        self,
        *,
        event: MonitorEvent,
        trade,
        config,
    ) -> StopLossUpdate | None:
        """
        Traite une bougie provenant
        du monitor Dynamic Stop Loss.

        Le prix utilisé est celui de la
        bougie du timeframe SL configuré
        pour le slot.
        """

        if not config.dynamic_stop_loss_enabled:
            return None

        metrics = (
            RiskMetricsBuilder
            .build_position_metrics(
                trade=trade,
                current_price=event.candle.close,
            )
        )

        position_side = (
            RiskMetricsBuilder
            .to_position_side(
                trade.side,
            )
        )

        return (
            self._dynamic_stop_loss
            .evaluate(
                metrics=metrics,
                side=position_side,
                config=self._dynamic_stop_loss_config,
            )
        )

    # ==========================================================
    # Dynamic Take Profit
    # ==========================================================

    async def _process_take_profit(
        self,
        *,
        metrics: TakeProfitMetrics | None,
        config,
    ) -> TakeProfitResult | None:
        """
        Traite une bougie provenant
        du monitor Dynamic Take Profit.

        Les TakeProfitMetrics sont fournies
        par le pipeline de monitoring TP.

        Le manager ne calcule pas :

        - ATR ;
        - volatilité ;
        - pivots ;
        - BOS ;
        - MSS ;
        - Sweep ;
        - target_price.

        Il transmet simplement les métriques
        au moteur Dynamic Take Profit.
        """

        if not config.dynamic_take_profit_enabled:
            return None

        if metrics is None:
            return None

        return (
            self._dynamic_take_profit
            .evaluate(
                metrics,
            )
        )