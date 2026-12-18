from __future__ import annotations

from typing import Any


class WebSocketConnection:
    """
    Vérifie l'état d'une connexion WebSocket.

    Responsabilités :
    - Vérifier si le WebSocket est connecté.
    """

    def __init__(
        self,
        *,
        websocket: Any | None = None,
    ) -> None:

        self._websocket = websocket

    async def check(self) -> bool:
        """
        Vérifie que le WebSocket est accessible.
        """
        if self._websocket is None:
            return False

        try:
            connection = await self._websocket.connect()

            await connection.close()

            return True

        except Exception:
            return False