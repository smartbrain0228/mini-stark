"""
Client WebSocket Binance Futures dédié au Risk Management.

Il transforme les klines clôturées en Candle puis délègue leur
distribution au WebSocketMonitor. Il ne contient aucune décision SL/TP.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import websockets

from market.candles import Candle

from .timeframe_monitor import TimeframeMonitor
from .websocket_monitor import MonitorEvent, WebSocketMonitor


BINANCE_FUTURES_WEBSOCKET_URL = "wss://fstream.binance.com/ws"

logger = logging.getLogger(__name__)

MonitorEventCallback = Callable[[MonitorEvent], Awaitable[object]]


class BinanceRiskManagementWebSocket:
    """
    Transport des klines Futures vers le monitoring Risk Management.

    Le composeur appelle ``sync_subscriptions`` après toute modification
    du TimeframeMonitor. Cette classe déduit alors l'union des streams
    sans connaître les règles des monitorings concernés.
    """

    def __init__(
        self,
        *,
        timeframe_monitor: TimeframeMonitor,
        websocket_monitor: WebSocketMonitor,
        event_callback: MonitorEventCallback,
        url: str = BINANCE_FUTURES_WEBSOCKET_URL,
        reconnect_initial_delay: float = 1.0,
        reconnect_max_delay: float = 30.0,
    ) -> None:
        self._timeframe_monitor = timeframe_monitor
        self._websocket_monitor = websocket_monitor
        self._event_callback = event_callback
        self._url = url
        self._reconnect_initial_delay = reconnect_initial_delay
        self._reconnect_max_delay = reconnect_max_delay

        self._running = False
        self._websocket: Any | None = None
        self._subscribed_streams: set[str] = set()
        self._command_id = 0
        self._connection_lock = asyncio.Lock()

    def streams(self) -> tuple[str, ...]:
        """Retourne l'union dédupliquée des streams demandés."""

        return tuple(
            sorted(
                {
                    self._stream_name(
                        symbol=config.symbol,
                        timeframe=config.timeframe,
                    )
                    for config in self._timeframe_monitor.configs()
                }
            )
        )

    async def run(self) -> None:
        """Maintient la connexion et resynchronise après reconnexion."""

        self._running = True
        delay = self._reconnect_initial_delay

        while self._running:
            try:
                async with websockets.connect(
                    self._url,
                    ping_interval=20,
                    ping_timeout=60,
                ) as websocket:
                    async with self._connection_lock:
                        self._websocket = websocket
                        self._subscribed_streams.clear()
                        await self._sync_subscriptions_locked()

                    delay = self._reconnect_initial_delay

                    async for message in websocket:
                        await self._process_message(message)

                        if not self._running:
                            break

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._running:
                    logger.warning(
                        "Connexion WebSocket Risk Management interrompue: %s",
                        exc,
                    )
            finally:
                async with self._connection_lock:
                    self._websocket = None
                    self._subscribed_streams.clear()

            if not self._running:
                break

            await asyncio.sleep(delay)
            delay = min(
                delay * 2,
                self._reconnect_max_delay,
            )

    async def stop(self) -> None:
        """Arrête la boucle et ferme proprement la connexion active."""

        self._running = False

        async with self._connection_lock:
            if self._websocket is not None:
                await self._websocket.close()

    async def sync_subscriptions(self) -> None:
        """
        Réconcilie les streams actifs avec TimeframeMonitor.configs().

        Cette méthode est sûre pendant la lecture : les commandes Binance
        et les changements de connexion sont sérialisés par le même verrou.
        """

        async with self._connection_lock:
            await self._sync_subscriptions_locked()

    async def _sync_subscriptions_locked(self) -> None:
        desired_streams = set(self.streams())

        if self._websocket is None:
            return

        streams_to_add = desired_streams - self._subscribed_streams
        streams_to_remove = self._subscribed_streams - desired_streams

        # Subscribe first so a configuration update does not create a gap.
        if streams_to_add:
            await self._send_command(
                method="SUBSCRIBE",
                streams=streams_to_add,
            )

        if streams_to_remove:
            await self._send_command(
                method="UNSUBSCRIBE",
                streams=streams_to_remove,
            )

        self._subscribed_streams = desired_streams

    async def _send_command(
        self,
        *,
        method: str,
        streams: set[str],
    ) -> None:
        self._command_id += 1

        await self._websocket.send(
            json.dumps(
                {
                    "method": method,
                    "params": sorted(streams),
                    "id": self._command_id,
                }
            )
        )

    async def _process_message(
        self,
        message: str | bytes,
    ) -> None:
        try:
            payload = json.loads(message)
        except (TypeError, json.JSONDecodeError):
            logger.warning("Message WebSocket Risk Management JSON invalide ignoré.")
            return

        if not isinstance(payload, dict):
            logger.warning("Message WebSocket Risk Management invalide ignoré.")
            return

        data = payload.get("data", payload)

        if not isinstance(data, dict):
            logger.warning("Payload WebSocket Risk Management invalide ignoré.")
            return

        if data.get("e") != "kline":
            return

        kline = data.get("k")

        if not isinstance(kline, dict) or not kline.get("x"):
            return

        try:
            symbol = str(kline["s"])
            timeframe = str(kline["i"])
            candle = Candle(
                time=int(kline["t"]),
                open=float(kline["o"]),
                high=float(kline["h"]),
                low=float(kline["l"]),
                close=float(kline["c"]),
                volume=float(kline["v"]),
            )
        except (KeyError, TypeError, ValueError):
            logger.warning("Kline Binance Futures invalide ignorée.")
            return

        events = await self._websocket_monitor.process_candle(
            symbol=symbol,
            timeframe=timeframe,
            candle=candle,
        )

        for event in events:
            try:
                await self._event_callback(event)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "Erreur du callback Risk Management pour %s %s.",
                    symbol,
                    timeframe,
                )

    @staticmethod
    def _stream_name(
        *,
        symbol: str,
        timeframe: str,
    ) -> str:
        return f"{symbol.lower()}@kline_{timeframe}"
