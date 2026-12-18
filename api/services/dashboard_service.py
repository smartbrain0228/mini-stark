"""
api/services/dashboard_service.py

Service de lecture asynchrone du Dashboard opérationnel (Lots E6.2 & E6.2.1).
- Encapsule exclusivement `TradingReadService` (`core/read_service.py`).
- Cache TTL court en mémoire (2s par défaut) pour protéger les gateways REST et Supabase en cas de rafales.
- Exécution bornée via `BoundedThreadedIoRunner` (`FASTAPI_MAX_CONCURRENT_IO_READS`) garantissant que
  les slots de concurrence ne sont libérés qu'à la fin effective de l'opération sous-jacente.
- Convertit les DTO immuables en schémas Pydantic v2 (`Decimal` -> `str`, `None` -> `null`, dates UTC).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import time
from typing import Optional

from config import settings as app_settings
from config.trading_mode import TradingEnvironment, resolve_trading_environment
from core.read_service import EnvironmentSnapshotDTO, TradingReadService

from api.schemas.dashboard import (
    AccountSummarySchema,
    DashboardOverviewSchema,
    EnvironmentSnapshotSchema,
    OperationalJournalEntrySchema,
    OrderSchema,
    PositionSchema,
    SlotOverviewSchema,
)
from api.security import ApiSecuritySettings, sanitize_sensitive_text

from .io_runner import ApiReadTimeoutError, BoundedThreadedIoRunner


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_environment(env: str | TradingEnvironment) -> TradingEnvironment:
    if isinstance(env, TradingEnvironment):
        return env
    raw = str(env or "").strip().upper()
    if raw not in ("PAPER", "DEMO", "LIVE"):
        raise ValueError(f"Environnement invalide '{env}'. Attendu : paper, demo ou live.")
    return resolve_trading_environment(raw)


class DashboardApiService:
    """
    Couche de service en lecture seule pour le Dashboard opérationnel.
    """

    def __init__(
        self,
        *,
        trading_read_service: TradingReadService,
        active_environment: TradingEnvironment | str | None = None,
        cache_ttl_sec: float | None = None,
        read_timeout_sec: float | None = None,
        max_concurrent_reads: int | None = None,
        max_waiting_reads: int | None = None,
        io_semaphore: asyncio.Semaphore | None = None,
        io_runner: BoundedThreadedIoRunner | None = None,
        security: ApiSecuritySettings | None = None,
    ) -> None:
        self._read_service = trading_read_service
        self._active_env = (
            _parse_environment(active_environment)
            if active_environment is not None
            else app_settings.TRADING_ENVIRONMENT
        )
        self._cache_ttl_sec = (
            float(cache_ttl_sec)
            if cache_ttl_sec is not None
            else float(app_settings.FASTAPI_DASHBOARD_CACHE_TTL_SEC)
        )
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
        self._cache: dict[tuple[TradingEnvironment, int], tuple[float, EnvironmentSnapshotDTO]] = {}

    @property
    def io_runner(self) -> BoundedThreadedIoRunner:
        return self._io_runner

    @property
    def active_environment(self) -> str:
        return self._active_env.value.lower()

    def clear_cache(self) -> None:
        self._cache.clear()

    async def aclose(self) -> None:
        await self._io_runner.aclose()

    def _sanitize_snapshot_schema(
        self,
        dto: EnvironmentSnapshotDTO,
    ) -> EnvironmentSnapshotSchema:
        schema = EnvironmentSnapshotSchema.model_validate(dto)
        if schema.error_message:
            sanitized_err = sanitize_sensitive_text(schema.error_message, self._security)
            schema = schema.model_copy(update={"error_message": sanitized_err})
        if schema.summary.error_message:
            sanitized_sum_err = sanitize_sensitive_text(schema.summary.error_message, self._security)
            schema = schema.model_copy(
                update={
                    "summary": schema.summary.model_copy(
                        update={"error_message": sanitized_sum_err}
                    )
                }
            )
        return schema

    async def _fetch_env_snapshot_dto(
        self,
        env: TradingEnvironment,
        *,
        journal_limit: int = 20,
    ) -> EnvironmentSnapshotDTO:
        limit = max(1, min(200, int(journal_limit)))
        cache_key = (env, limit)
        now_mono = time.monotonic()

        if self._cache_ttl_sec > 0:
            cached = self._cache.get(cache_key)
            if cached is not None:
                ts, snap_dto = cached
                if (now_mono - ts) <= self._cache_ttl_sec:
                    return snap_dto

        snap_dto = await self._io_runner.run_async(
            f"dashboard.get_environment_snapshot({env.value})",
            lambda: self._read_service.get_environment_snapshot(env, journal_limit=limit),
            timeout_sec=self._read_timeout_sec,
        )

        if self._cache_ttl_sec > 0:
            self._cache[cache_key] = (time.monotonic(), snap_dto)
        return snap_dto

    async def get_environment_snapshot(
        self,
        environment: str | TradingEnvironment,
        *,
        journal_limit: int = 20,
    ) -> EnvironmentSnapshotSchema:
        env = _parse_environment(environment)
        dto = await self._fetch_env_snapshot_dto(env, journal_limit=journal_limit)
        return self._sanitize_snapshot_schema(dto)

    async def get_overview(
        self,
        *,
        journal_limit: int = 10,
    ) -> DashboardOverviewSchema:
        envs = (TradingEnvironment.PAPER, TradingEnvironment.DEMO, TradingEnvironment.LIVE)
        dtos = await asyncio.gather(
            *(self._fetch_env_snapshot_dto(env, journal_limit=journal_limit) for env in envs)
        )
        schemas_by_env: dict[str, EnvironmentSnapshotSchema] = {}
        total_open = 0
        total_pending = 0
        all_ok = True

        for env, dto in zip(envs, dtos):
            schema = self._sanitize_snapshot_schema(dto)
            key = env.value.lower()
            schemas_by_env[key] = schema
            total_open += len(schema.open_positions)
            total_pending += len(schema.pending_orders)
            if not schema.source_ok:
                all_ok = False

        return DashboardOverviewSchema(
            active_environment=self.active_environment,
            environments=schemas_by_env,
            total_open_positions_count=total_open,
            total_pending_orders_count=total_pending,
            all_sources_ok=all_ok,
            generated_at=_utc_now(),
        )

    async def get_balances(
        self,
        *,
        environment: Optional[str | TradingEnvironment] = None,
    ) -> tuple[AccountSummarySchema, ...]:
        if environment is not None:
            snap = await self.get_environment_snapshot(environment, journal_limit=1)
            return (snap.summary,)
        overview = await self.get_overview(journal_limit=1)
        return tuple(overview.environments[k].summary for k in ("paper", "demo", "live"))

    async def get_slots(
        self,
        *,
        environment: Optional[str | TradingEnvironment] = None,
    ) -> tuple[SlotOverviewSchema, ...]:
        if environment is not None:
            snap = await self.get_environment_snapshot(environment, journal_limit=1)
            return snap.slots
        overview = await self.get_overview(journal_limit=1)
        slots: list[SlotOverviewSchema] = []
        for k in ("paper", "demo", "live"):
            slots.extend(overview.environments[k].slots)
        return tuple(slots)

    async def get_open_positions(
        self,
        *,
        environment: Optional[str | TradingEnvironment] = None,
        symbol: Optional[str] = None,
        slot_id: Optional[str] = None,
    ) -> tuple[PositionSchema, ...]:
        if environment is not None:
            positions = list(
                (await self.get_environment_snapshot(environment, journal_limit=1)).open_positions
            )
        else:
            overview = await self.get_overview(journal_limit=1)
            positions = []
            for k in ("paper", "demo", "live"):
                positions.extend(overview.environments[k].open_positions)

        if symbol:
            sym_upper = symbol.strip().upper()
            positions = [p for p in positions if p.symbol.upper() == sym_upper]
        if slot_id:
            slot_clean = slot_id.strip()
            positions = [p for p in positions if p.slot_id == slot_clean]
        return tuple(positions)

    async def get_pending_orders(
        self,
        *,
        environment: Optional[str | TradingEnvironment] = None,
        slot_id: Optional[str] = None,
    ) -> tuple[OrderSchema, ...]:
        if environment is not None:
            orders = list(
                (await self.get_environment_snapshot(environment, journal_limit=1)).pending_orders
            )
        else:
            overview = await self.get_overview(journal_limit=1)
            orders = []
            for k in ("paper", "demo", "live"):
                orders.extend(overview.environments[k].pending_orders)

        if slot_id:
            slot_clean = slot_id.strip()
            orders = [o for o in orders if o.slot_id == slot_clean]
        return tuple(orders)

    async def get_recent_closed_trades(
        self,
        *,
        environment: Optional[str | TradingEnvironment] = None,
        limit: int = 20,
    ) -> tuple[OperationalJournalEntrySchema, ...]:
        bounded_limit = max(1, min(100, int(limit)))
        if environment is not None:
            snap = await self.get_environment_snapshot(environment, journal_limit=bounded_limit)
            return snap.closed_journal[:bounded_limit]

        overview = await self.get_overview(journal_limit=bounded_limit)
        combined: list[OperationalJournalEntrySchema] = []
        for k in ("paper", "demo", "live"):
            combined.extend(overview.environments[k].closed_journal)
        min_dt = datetime.min.replace(tzinfo=timezone.utc)
        combined.sort(
            key=lambda e: e.closed_at or e.opened_at or min_dt,
            reverse=True,
        )
        return tuple(combined[:bounded_limit])
