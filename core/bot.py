"""
core/bot.py

Classe principale du bot.
"""

from __future__ import annotations

from core.startup import Startup


class Bot:
    """
    Représente le bot de trading.
    """

    def __init__(self) -> None:
        self.startup = Startup()
        self.bootstrap = None

    async def start(self) -> None:
        """
        Démarre le bot.
        """

        self.bootstrap = await self.startup.start()

    async def stop(self) -> None:
        """
        Arrête le bot.
        """

        if self.bootstrap is not None:
            await self.bootstrap.shutdown()