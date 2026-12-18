"""
core/shutdown.py

Arrêt propre du bot.
"""

from __future__ import annotations

from core.bootstrap import Bootstrap


class Shutdown:
    """
    Gère l'arrêt du bot.
    """

    def __init__(self, bootstrap: Bootstrap) -> None:
        self.bootstrap = bootstrap

    async def stop(self) -> None:
        """
        Arrête tous les composants du bot.
        """

        await self.bootstrap.shutdown()