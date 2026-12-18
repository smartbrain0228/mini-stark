"""
api/services/journal_service.py

Service de lecture asynchrone du journal historique et des statistiques (Lots E6.2 & E6.2.1).
- Délègue 100 % des lectures et des calculs financiers à `JournalQueryService` (`core/journal_query_service.py`).
- Déporte toutes les lectures synchrones SQLite / Supabase hors de l'event loop via `BoundedThreadedIoRunner`.
- Garantit que la limite de concurrence (`FASTAPI_MAX_CONCURRENT_IO_READS`) est maintenue jusqu'à la fin
  effective du thread OS, même lorsqu'un appelant HTTP expire en timeout (`ApiReadTimeoutError`).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, Callable, Optional, TypeVar

from config import settings as app_settings
from core.journal_query_service import JournalFilter, JournalQueryService

from api.schemas.analytics import (
    CumulativePnlPointSchema,
    EnvironmentComparisonResponseSchema,
    JournalPerformanceSchema,
    JournalStatisticsSchema,
)
from api.schemas.journal import (
    JournalEntrySchema,
    JournalFilterSchema,
    JournalQueryResponseSchema,
)
from api.security import ApiSecuritySettings, sanitize_sensitive_text

from .io_runner import ApiReadTimeoutError, BoundedThreadedIoRunner

T = TypeVar("T")


class TradeNotFoundError(LookupError):
    """Raised when a specific historical trade entry is not found."""

    def __init__(self, trading_mode: str, source_trade_id: str) -> None:
        super().__init__(
            f"Trade introuvable pour trading_mode='{trading_mode}', source_trade_id='{source_trade_id}'."
        )
        self.trading_mode = trading_mode
        self.source_trade_id = source_trade_id


class JournalApiService:
    """
    Wrapper asynchrone non-bloquant autour de `JournalQueryService`.
    Aucune logique de calcul financier n'est réimplémentée ici.
    """

    def __init__(
        self,
        *,
        journal_query_service: JournalQueryService,
        read_timeout_sec: float | None = None,
        max_concurrent_reads: int | None = None,
        max_waiting_reads: int | None = None,
        io_semaphore: asyncio.Semaphore | None = None,
        io_runner: BoundedThreadedIoRunner | None = None,
        security: ApiSecuritySettings | None = None,
    ) -> None:
        self._query_service = journal_query_service
        self._read_timeout_sec = max(
            0.01,
            float(read_timeout_sec)
            if read_timeout_sec is not None
            else float(app_settings.FASTAPI_READ_TIMEOUT_SEC),
        )
        max_conc = max(
            1,
            int(max_concurrent_reads)
            if max_concurrent_reads is not None
            else int(app_settings.FASTAPI_MAX_CONCURRENT_IO_READS),
        )
        self._io_runner = (
            io_runner
            if io_runner is not None
            else BoundedThreadedIoRunner(
                max_concurrent_reads=max_conc,
                read_timeout_sec=self._read_timeout_sec,
                max_waiting_reads=max_waiting_reads,
                semaphore=io_semaphore,
            )
        )
        self._security = security

    @property
    def io_runner(self) -> BoundedThreadedIoRunner:
        return self._io_runner

    @property
    def max_concurrent_reads(self) -> int:
        return self._io_runner.max_concurrent_reads

    async def aclose(self) -> None:
        await self._io_runner.aclose()

    async def _run_bounded_io(
        self,
        operation_name: str,
        func: Callable[..., T],
        *args: Any,
        **kwargs: Any,
    ) -> T:
        return await self._io_runner.run_sync(
            operation_name,
            func,
            *args,
            timeout_sec=self._read_timeout_sec,
            **kwargs,
        )

    @staticmethod
    def _coerce_filter(
        journal_filter: Optional[JournalFilter | JournalFilterSchema],
    ) -> JournalFilter:
        if journal_filter is None:
            return JournalFilter().normalized()
        if isinstance(journal_filter, JournalFilterSchema):
            return journal_filter.to_domain_filter()
        if isinstance(journal_filter, JournalFilter):
            return journal_filter.normalized()
        raise TypeError(f"Type de filtre non supporté : {type(journal_filter)!r}")

    def _sanitize_stats_schema(self, dto: Any) -> JournalStatisticsSchema:
        schema = JournalStatisticsSchema.model_validate(dto)
        if schema.error_message:
            schema = schema.model_copy(
                update={
                    "error_message": sanitize_sensitive_text(
                        schema.error_message, self._security
                    )
                }
            )
        return schema

    async def query_trades(
        self,
        journal_filter: Optional[JournalFilter | JournalFilterSchema] = None,
    ) -> JournalQueryResponseSchema:
        domain_filter = self._coerce_filter(journal_filter)
        dto = await self._run_bounded_io(
            "journal.query_trades",
            self._query_service.query_trades,
            domain_filter,
        )
        schema = JournalQueryResponseSchema.model_validate(dto)
        if schema.error_message:
            schema = schema.model_copy(
                update={
                    "error_message": sanitize_sensitive_text(
                        schema.error_message, self._security
                    )
                }
            )
        return schema

    async def get_trade_detail(
        self,
        *,
        source_trade_id: str,
        trading_mode: Optional[str] = None,
    ) -> JournalEntrySchema:
        cleaned_id = str(source_trade_id or "").strip()
        if not cleaned_id:
            raise ValueError("source_trade_id ne peut pas être vide.")

        cleaned_mode: Optional[str] = (
            str(trading_mode).strip().lower()
            if (trading_mode is not None and str(trading_mode).strip())
            else None
        )

        target_id = cleaned_id
        if cleaned_mode is None and ":" in cleaned_id:
            prefix, suffix = cleaned_id.split(":", 1)
            if prefix.strip().lower() in ("paper", "demo", "live") and suffix.strip():
                cleaned_mode = prefix.strip().lower()
                target_id = suffix.strip()

        flt = JournalFilter(
            trading_mode=cleaned_mode,
            page=1,
            page_size=200,
        ).normalized()
        dto = await self._run_bounded_io(
            f"journal.get_trade_detail({cleaned_mode or 'all'},{target_id})",
            self._query_service.query_trades,
            flt,
        )
        for item in dto.items:
            mode_matches = (cleaned_mode is None) or (item.trading_mode == cleaned_mode)
            id_matches = (
                item.source_trade_id == target_id
                or item.source_trade_id == cleaned_id
                or item.client_trade_uid == cleaned_id
            )
            if mode_matches and id_matches:
                return JournalEntrySchema.model_validate(item)

        raise TradeNotFoundError(
            trading_mode=cleaned_mode or "all",
            source_trade_id=cleaned_id,
        )

    async def get_statistics(
        self,
        journal_filter: Optional[JournalFilter | JournalFilterSchema] = None,
    ) -> JournalStatisticsSchema:
        domain_filter = self._coerce_filter(journal_filter)
        dto = await self._run_bounded_io(
            "analytics.get_statistics",
            self._query_service.get_statistics,
            domain_filter,
        )
        return self._sanitize_stats_schema(dto)

    async def get_performance_by_category(
        self,
        group_by: str,
        journal_filter: Optional[JournalFilter | JournalFilterSchema] = None,
    ) -> tuple[JournalPerformanceSchema, ...]:
        domain_filter = self._coerce_filter(journal_filter)
        dtos = await self._run_bounded_io(
            f"analytics.get_performance_by_category({group_by})",
            self._query_service.get_performance_by_category,
            group_by,
            domain_filter,
        )
        results: list[JournalPerformanceSchema] = []
        for item in dtos:
            stats_schema = self._sanitize_stats_schema(item.statistics)
            results.append(
                JournalPerformanceSchema(
                    group_by=item.group_by,
                    group_key=item.group_key,
                    statistics=stats_schema,
                )
            )
        return tuple(results)

    async def get_equity_and_drawdown_curve(
        self,
        journal_filter: Optional[JournalFilter | JournalFilterSchema] = None,
    ) -> tuple[CumulativePnlPointSchema, ...]:
        domain_filter = self._coerce_filter(journal_filter)
        dtos = await self._run_bounded_io(
            "analytics.get_equity_and_drawdown_curve",
            self._query_service.get_equity_and_drawdown_curve,
            domain_filter,
        )
        return tuple(CumulativePnlPointSchema.model_validate(pt) for pt in dtos)

    async def compare_environments(
        self,
        journal_filter: Optional[JournalFilter | JournalFilterSchema] = None,
    ) -> EnvironmentComparisonResponseSchema:
        domain_filter = self._coerce_filter(journal_filter)
        dtos_by_env = await self._run_bounded_io(
            "analytics.compare_environments",
            self._query_service.compare_environments,
            domain_filter,
        )
        mapped = {
            mode: self._sanitize_stats_schema(stats_dto)
            for mode, stats_dto in dtos_by_env.items()
        }
        return EnvironmentComparisonResponseSchema(
            environments=mapped,
            generated_at=datetime.now(timezone.utc),
        )
