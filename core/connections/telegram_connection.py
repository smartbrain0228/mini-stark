from __future__ import annotations

from telegram.bot import TelegramBot


class TelegramConnection:
    """
    Vérifie l'état de la connexion Telegram.

    Responsabilités :
    - Vérifier que le bot Telegram est accessible.
    """

    def __init__(
        self,
        *,
        telegram: TelegramBot,
    ) -> None:

        self._telegram = telegram

    async def check(self) -> bool:
        """
        Vérifie que Telegram est accessible.
        """

        try:

            await self._telegram.get_me()

            return True

        except Exception:
            return False