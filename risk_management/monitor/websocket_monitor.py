"""
risk_management/monitor/websocket_monitor.py

Distribue les bougies reçues du WebSocket
vers les configurations de surveillance.

Le monitor ne connaît ni le Stop Loss,
ni le Take Profit,
ni le Break Even.

Il détermine uniquement quelles
configurations doivent être notifiées.
"""

from __future__ import annotations

from dataclasses import dataclass

from core.models.slot import Slot
from market.candles import Candle

from .timeframe_monitor import (
    MonitorType,
    TimeframeMonitor,
)


@dataclass(slots=True, frozen=True)
class MonitorEvent:
    """
    Événement transmis au manager.

    Identifie uniquement la configuration
    de surveillance concernée.

    Aucune logique métier n'est exécutée
    par le monitor.
    """

    slot: Slot

    symbol: str

    timeframe: str

    candle: Candle

    monitor_type: MonitorType


class WebSocketMonitor:
    """
    Distribue les bougies aux configurations
    concernées.

    Compatible avec :

    - 10 configurations Démo ;
    - 5 configurations Live ;
    - plusieurs surveillances par slot ;
    - des timeframes indépendants pour le
      Dynamic Stop Loss et le Dynamic Take Profit.
    """

    def __init__(
        self,
        timeframe_monitor: TimeframeMonitor,
    ) -> None:

        self._timeframe_monitor = (
            timeframe_monitor
        )

    async def process_candle(
        self,
        *,
        symbol: str,
        timeframe: str,
        candle: Candle,
    ) -> tuple[MonitorEvent, ...]:
        """
        Recherche toutes les configurations
        qui surveillent cette bougie.

        Retourne un événement par abonnement
        correspondant.
        """

        configs = (
            self._timeframe_monitor
            .get_matching_configs(
                symbol=symbol,
                timeframe=timeframe,
            )
        )

        return tuple(
            MonitorEvent(
                slot=config.slot,
                symbol=symbol,
                timeframe=timeframe,
                candle=candle,
                monitor_type=config.monitor_type,
            )
            for config in configs
        )