from __future__ import annotations

import sys

from loguru import logger


class LogManager:
    """
    Responsable de la journalisation du bot.

    Utilise Loguru pour enregistrer :
    - les informations,
    - les avertissements,
    - les erreurs,
    - les exceptions.

    Plus tard, ce manager pourra également :
    - envoyer les erreurs à Telegram ;
    - sauvegarder les logs dans Supabase ;
    - écrire dans des fichiers de rotation.
    """

    def __init__(self) -> None:

        logger.remove()

        logger.add(
            sys.stdout,
            level="INFO",
            colorize=True,
            enqueue=True,
        )

        self._logger = logger

    def info(
        self,
        message: str,
    ) -> None:

        self._logger.info(message)

    def warning(
        self,
        message: str,
    ) -> None:

        self._logger.warning(message)

    def error(
        self,
        message: str,
    ) -> None:

        self._logger.error(message)

    def exception(
        self,
        message: str,
    ) -> None:

        self._logger.exception(message)


LOGGER = LogManager()