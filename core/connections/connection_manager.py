from __future__ import annotations

from core.connections.binance_connection import (
    BinanceConnection,
)
from core.connections.supabase_connection import (
    SupabaseConnection,
)
from core.connections.telegram_connection import (
    TelegramConnection,
)
from core.connections.websocket_connection import (
    WebSocketConnection,
)


class ConnectionManager:
    """
    Orchestre toutes les connexions du bot.

    Responsabilités :
    - Vérifier Binance REST.
    - Vérifier Binance WebSocket.
    - Vérifier Supabase.
    - Vérifier Telegram.
    - Retourner l'état global du système.
    """

    def __init__(
        self,
        *,
        binance: BinanceConnection,
        websocket: WebSocketConnection,
        supabase: SupabaseConnection,
        telegram: TelegramConnection,
    ) -> None:

        self._binance = binance
        self._websocket = websocket
        self._supabase = supabase
        self._telegram = telegram

    async def check_binance(
        self,
    ) -> bool:
        """
        Vérifie Binance REST.
        """

        return await self._binance.check()

    async def check_websocket(
        self,
    ) -> bool:
        """
        Vérifie Binance WebSocket.
        """

        return await self._websocket.check()

    async def check_supabase(
        self,
    ) -> bool:
        """
        Vérifie Supabase.
        """

        return await self._supabase.check()

    async def check_telegram(
        self,
    ) -> bool:
        """
        Vérifie Telegram.
        """

        return await self._telegram.check()

    async def check_all(
        self,
    ) -> bool:
        """
        Vérifie que toutes les connexions sont opérationnelles.
        """

        binance_ok = await self.check_binance()
        websocket_ok = await self.check_websocket()
        supabase_ok = await self.check_supabase()
        telegram_ok = await self.check_telegram()

        return (
            binance_ok
            and websocket_ok
            and supabase_ok
            and telegram_ok
        )