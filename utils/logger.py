from __future__ import annotations

import sys

from loguru import logger


def configure_logger() -> None:
    """
    Configure Loguru pour le projet.
    """

    logger.remove()

    logger.add(
        sys.stdout,
        level="INFO",
        colorize=True,
        enqueue=True,
        backtrace=True,
        diagnose=True,
    )