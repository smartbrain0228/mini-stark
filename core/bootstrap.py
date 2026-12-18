"""
core/bootstrap.py

Construit les composants principaux du bot.
"""

from __future__ import annotations

from core.connections import (
    BinanceConnection,
    ConnectionManager,
    SupabaseConnection,
    TelegramConnection,
    WebSocketConnection,
)


class Bootstrap:
    """
    Construit et assemble tous les composants
    nécessaires au fonctionnement du bot.
    """

    def __init__(self) -> None:

        self.binance = BinanceConnection()
        self.telegram = TelegramConnection()
        self.websocket = WebSocketConnection()
        self.supabase = SupabaseConnection()

        self.connection_manager = ConnectionManager(
            binance=self.binance,
            websocket=self.websocket,
            supabase=self.supabase,
            telegram=self.telegram,
        )