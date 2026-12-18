"""Moteur de paper trading local, sans dépendance aux APIs privées."""

from .execution_engine import PaperExecutionEngine
from .journal_sync import PaperJournalSyncWorker
from .models import (
    VirtualBalance,
    VirtualOrder,
    VirtualOrderStatus,
    VirtualPosition,
    VirtualPositionStatus,
)
from .repository import InMemoryPaperRepository
from .sqlite_repository import PaperPersistenceCorruptionError, SqlitePaperRepository

__all__ = [
    "InMemoryPaperRepository",
    "PaperExecutionEngine",
    "PaperJournalSyncWorker",
    "PaperPersistenceCorruptionError",
    "SqlitePaperRepository",
    "VirtualBalance",
    "VirtualOrder",
    "VirtualOrderStatus",
    "VirtualPosition",
    "VirtualPositionStatus",
]
