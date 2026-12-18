from __future__ import annotations

from typing import Any


class BinanceConnection:
    """
    Vérifie l'état de la connexion Binance.

    Responsabilités :
    - Vérifier la connexion Spot.
    - Vérifier la connexion Futures.
    """

    def __init__(
        self,
        *,
        spot_gateway: Any | None = None,
        futures_gateway: Any | None = None,
    ) -> None:

        self._spot = spot_gateway
        self._futures = futures_gateway

    async def check_spot(self) -> bool:
        """
        Vérifie la connexion Spot.
        """
        if self._spot is None:
            return False

        try:
            await self._spot.ping()
            return True

        except Exception:
            return False

    async def check_futures(self) -> bool:
        """
        Vérifie la connexion Futures.
        """
        if self._futures is None:
            return False

        try:
            await self._futures.ping()
            return True

        except Exception:
            return False

    async def check(self) -> bool:
        """
        Vérifie que Spot et Futures sont accessibles.
        """

        return (
            await self.check_spot()
            and await self.check_futures()
        )