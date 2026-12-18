"""
api/services/monitoring_service.py

Service d'observabilité et de supervision en lecture seule (Lots E6.2 & E6.2.1).
- Lit exclusivement les métriques et états exposés par les composants existants :
  `OkxPythonMarketDataClient`, `ExchangeOutboxRepository`, `ExchangeSyncWorker`,
  `PaperJournalSyncWorker`, `SqlitePaperRepository`, `SUPABASE` et `TradingReadService`.
- Utilise `BoundedThreadedIoRunner` pour garantir que le sémaphore de concurrence
  n'est libéré qu'à la fin effective des opérations I/O.
- Ne modifie aucun état, ne démarre ni n'arrête aucun worker.
- Expurge systématiquement tous les messages d'erreur de tout secret via `sanitize_sensitive_text`.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import inspect
from typing import Any, Callable, Optional

from config import settings as app_settings
from core.read_service import TradingReadService

from api.schemas.common import HealthResponseSchema
from api.schemas.monitoring import (
    KnownErrorEntrySchema,
    MarketReceiverStatusSchema,
    MonitoringOverviewSchema,
    PythonEngineStatusSchema,
    StorageStatusSchema,
    SyncWorkersStatusSchema,
)
from api.security import ApiSecuritySettings, sanitize_sensitive_text

from .io_runner import ApiReadTimeoutError, BoundedThreadedIoRunner


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class MonitoringReadService:
    """
    Agrégateur strictement READ-ONLY des métriques de supervision de Stark.
    """

    def __init__(
        self,
        *,
        started_at: datetime | None = None,
        active_environment: str | None = None,
        market_data_provider: str | None = None,
        trading_read_service: TradingReadService | None = None,
        market_data_client: Any | None = None,
        spot_ws: Any | None = None,
        futures_ws: Any | None = None,
        supabase_manager: Any | None = None,
        paper_sqlite_repo: Any | None = None,
        paper_sync_worker: Any | None = None,
        exchange_outbox_repo: Any | None = None,
        exchange_sync_worker: Any | None = None,
        read_timeout_sec: float | None = None,
        max_concurrent_reads: int | None = None,
        max_waiting_reads: int | None = None,
        io_semaphore: asyncio.Semaphore | None = None,
        io_runner: BoundedThreadedIoRunner | None = None,
        security: ApiSecuritySettings | None = None,
        extra_errors_getter: Optional[Callable[[], list[tuple[str, str]]]] = None,
    ) -> None:
        self._started_at = (started_at or _utc_now()).astimezone(timezone.utc)
        raw_env = active_environment or getattr(app_settings.TRADING_ENVIRONMENT, "value", "demo")
        self._active_env = str(raw_env).strip().lower()
        self._market_provider = str(
            market_data_provider or app_settings.MARKET_DATA_PROVIDER
        ).strip().upper()

        self._trading_read = trading_read_service
        self._market_data_client = market_data_client
        self._spot_ws = spot_ws
        self._futures_ws = futures_ws
        self._supabase = supabase_manager
        self._paper_repo = paper_sqlite_repo
        self._paper_worker = paper_sync_worker
        self._outbox_repo = exchange_outbox_repo
        self._exchange_worker = exchange_sync_worker
        self._extra_errors_getter = extra_errors_getter
        self._security = security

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

    @property
    def io_runner(self) -> BoundedThreadedIoRunner:
        return self._io_runner

    @property
    def started_at(self) -> datetime:
        return self._started_at

    def uptime_sec(self) -> float:
        return max(0.0, (_utc_now() - self._started_at).total_seconds())

    async def aclose(self) -> None:
        await self._io_runner.aclose()

    def _sanitize(self, msg: Optional[str]) -> Optional[str]:
        return sanitize_sensitive_text(msg, self._security)

    async def get_health(self) -> HealthResponseSchema:
        storage = await self.get_storage_status()
        market = await self.get_market_status()
        is_degraded = storage.paper_sqlite_quarantined or (
            self._active_env in ("demo", "live") and not storage.supabase_connected
        ) or (market.running and not market.ws_connected)

        return HealthResponseSchema(
            status="degraded" if is_degraded else "ok",
            app_name=str(app_settings.APP_NAME),
            environment=self._active_env,
            market_data_provider=self._market_provider,
            uptime_sec=self.uptime_sec(),
            timestamp=_utc_now(),
        )

    async def get_engine_status(self) -> PythonEngineStatusSchema:
        configured_count = 0
        active_count = 0
        if self._trading_read is not None:
            try:
                snaps = await self._io_runner.run_async(
                    "monitoring.get_engine_status",
                    lambda: self._trading_read.get_global_snapshot(journal_limit=1),
                    timeout_sec=self._read_timeout_sec,
                )
                for snap in snaps.values():
                    for slot in snap.slots:
                        if slot.state != "UNCONFIGURED":
                            configured_count += 1
                        if slot.state in ("ACTIVE", "WAITING_DATA"):
                            active_count += 1
            except ApiReadTimeoutError:
                raise
            except Exception:
                pass

        return PythonEngineStatusSchema(
            running=True,
            started_at=self._started_at,
            uptime_sec=self.uptime_sec(),
            active_environment=self._active_env,
            configured_slots_count=configured_count,
            active_slots_count=active_count,
        )

    async def get_market_status(self) -> MarketReceiverStatusSchema:
        if self._market_data_client is not None:
            metrics = (
                self._market_data_client.get_metrics()
                if hasattr(self._market_data_client, "get_metrics")
                else {}
            )
            connected = bool(
                metrics.get("connected", getattr(self._market_data_client, "is_connected", False))
            )
            running = bool(
                metrics.get("running", getattr(self._market_data_client, "is_running", False))
            )
            hb_timeouts = int(getattr(self._market_data_client, "heartbeat_timeouts_count", 0))
            last_err = self._sanitize(
                metrics.get("last_error", getattr(self._market_data_client, "last_error", None))
            )
            raw_streams = metrics.get("subscribed_streams") or ()
            return MarketReceiverStatusSchema(
                provider=str(metrics.get("provider") or self._market_provider),
                ws_connected=connected,
                running=running,
                session_id=metrics.get("session_id"),
                last_seq=int(metrics.get("last_seq") or 0),
                subscribed_streams_count=int(
                    metrics.get("subscribed_streams_count") or len(raw_streams)
                ),
                subscribed_streams=tuple(str(s) for s in raw_streams),
                candles_received_count=int(metrics.get("candles_received_count") or 0),
                reconnect_count=int(metrics.get("reconnect_count") or 0),
                heartbeat_timeouts_count=hb_timeouts,
                overflow_count=int(metrics.get("overflow_count") or 0),
                last_candle_received_at=dict(metrics.get("last_candle_received_at") or {}),
                last_error=last_err,
            )

        # Fallback to Python WebSocket adapters (spot_ws / futures_ws) if configured
        ws_candidates = [w for w in (self._spot_ws, self._futures_ws) if w is not None]
        if ws_candidates:
            running = any(bool(getattr(w, "is_running", False)) for w in ws_candidates)
            connected = all(bool(getattr(w, "is_connected", False)) for w in ws_candidates)
            candles_total = sum(int(getattr(w, "candles_received_count", 0)) for w in ws_candidates)
            reconnects_total = sum(int(getattr(w, "reconnect_count", 0)) for w in ws_candidates)
            streams_set: set[str] = set()
            last_candles: dict[str, str] = {}
            errors: list[str] = []
            for w in ws_candidates:
                if hasattr(w, "subscribed_streams"):
                    streams_set.update(str(s) for s in w.subscribed_streams())
                if hasattr(w, "last_candle_received_at"):
                    last_candles.update(dict(getattr(w, "last_candle_received_at") or {}))
                w_err = getattr(w, "last_error", None)
                if w_err:
                    errors.append(str(w_err))
            return MarketReceiverStatusSchema(
                provider=self._market_provider,
                ws_connected=connected,
                running=running,
                session_id=None,
                last_seq=0,
                subscribed_streams_count=len(streams_set),
                subscribed_streams=tuple(sorted(streams_set)),
                candles_received_count=candles_total,
                reconnect_count=reconnects_total,
                heartbeat_timeouts_count=0,
                overflow_count=0,
                last_candle_received_at=last_candles,
                last_error=self._sanitize(" ; ".join(errors)) if errors else None,
            )

        return MarketReceiverStatusSchema(
            provider=self._market_provider,
            ws_connected=False,
            running=False,
        )

    async def get_storage_status(self) -> StorageStatusSchema:
        supabase_connected = False
        if self._supabase is not None:
            is_conn_attr = getattr(self._supabase, "is_connected", False)
            supabase_connected = bool(is_conn_attr() if callable(is_conn_attr) else is_conn_attr)

        paper_enabled = bool(self._paper_repo is not None or app_settings.ENABLE_PAPER_PERSISTENCE)
        paper_quarantined = bool(getattr(self._paper_repo, "is_quarantined", False))
        paper_q_reason = self._sanitize(getattr(self._paper_repo, "quarantine_reason", None))
        paper_schema_v = (
            str(getattr(self._paper_repo, "SCHEMA_VERSION", "3"))
            if self._paper_repo is not None
            else None
        )

        outbox_open = bool(getattr(self._outbox_repo, "is_open", False))
        local_slots = bool(app_settings.ENABLE_LOCAL_SLOT_CONFIGS)

        return StorageStatusSchema(
            supabase_connected=supabase_connected,
            paper_sqlite_enabled=paper_enabled,
            paper_sqlite_quarantined=paper_quarantined,
            paper_sqlite_quarantine_reason=paper_q_reason,
            paper_sqlite_schema_version=paper_schema_v,
            outbox_sqlite_open=outbox_open,
            local_slot_configs_enabled=local_slots,
        )

    async def get_workers_status(self) -> SyncWorkersStatusSchema:
        paper_worker_running = bool(getattr(self._paper_worker, "is_running", False))
        paper_synced_total = int(getattr(self._paper_worker, "synced_total", 0))
        paper_sync_errors = int(getattr(self._paper_worker, "sync_errors", 0))
        paper_consec_fail = int(getattr(self._paper_worker, "consecutive_failures", 0))
        paper_unsynced = int(getattr(self._paper_worker, "unsynced_count", 0))

        if (
            self._paper_repo is not None
            and hasattr(self._paper_repo, "count_unsynced_journal_entries")
            and not bool(getattr(self._paper_repo, "is_quarantined", False))
        ):
            try:
                fn = self._paper_repo.count_unsynced_journal_entries
                if inspect.iscoroutinefunction(fn):
                    paper_unsynced = int(
                        await self._io_runner.run_async(
                            "monitoring.count_unsynced_journal_entries",
                            fn,
                            timeout_sec=self._read_timeout_sec,
                        )
                    )
                else:
                    paper_unsynced = int(
                        await self._io_runner.run_sync(
                            "monitoring.count_unsynced_journal_entries",
                            fn,
                            timeout_sec=self._read_timeout_sec,
                        )
                    )
            except ApiReadTimeoutError:
                raise
            except Exception:
                pass

        ex_running = bool(getattr(self._exchange_worker, "_running", False))
        ex_succeeded = int(getattr(self._exchange_worker, "events_succeeded", 0))
        ex_failed = int(getattr(self._exchange_worker, "events_failed", 0))
        ex_catchup = int(getattr(self._exchange_worker, "catchup_synced", 0))
        ex_consec_fail = int(getattr(self._exchange_worker, "consecutive_failures", 0))

        outbox_pending = 0
        outbox_synced = 0
        outbox_failed = 0
        oldest_age: Optional[float] = None

        if self._outbox_repo is not None and hasattr(self._outbox_repo, "get_metrics"):
            try:
                m_fn = self._outbox_repo.get_metrics
                if inspect.iscoroutinefunction(m_fn):
                    metrics = await self._io_runner.run_async(
                        "monitoring.outbox.get_metrics",
                        m_fn,
                        timeout_sec=self._read_timeout_sec,
                    )
                else:
                    metrics = await self._io_runner.run_sync(
                        "monitoring.outbox.get_metrics",
                        m_fn,
                        timeout_sec=self._read_timeout_sec,
                    )
                outbox_pending = int(metrics.get("pending_count") or 0)
                outbox_synced = int(metrics.get("synced_count") or 0)
                outbox_failed = int(metrics.get("failed_count") or 0)
                raw_age = metrics.get("oldest_pending_age_sec")
                oldest_age = float(raw_age) if raw_age is not None else None
            except ApiReadTimeoutError:
                raise
            except Exception:
                pass

        return SyncWorkersStatusSchema(
            paper_sync_enabled=bool(
                app_settings.ENABLE_PAPER_JOURNAL_SYNC or self._paper_worker is not None
            ),
            paper_worker_running=paper_worker_running,
            paper_unsynced_count=paper_unsynced,
            paper_synced_total=paper_synced_total,
            paper_sync_errors=paper_sync_errors,
            paper_consecutive_failures=paper_consec_fail,
            exchange_worker_running=ex_running,
            outbox_pending_count=outbox_pending,
            outbox_synced_count=outbox_synced,
            outbox_failed_count=outbox_failed,
            outbox_oldest_pending_age_sec=oldest_age,
            exchange_events_succeeded=ex_succeeded,
            exchange_events_failed=ex_failed,
            exchange_catchup_synced=ex_catchup,
            exchange_consecutive_failures=ex_consec_fail,
        )

    async def get_recent_errors(self, *, limit: int = 50) -> tuple[KnownErrorEntrySchema, ...]:
        bounded_limit = max(1, min(200, int(limit)))
        now = _utc_now()
        entries: list[KnownErrorEntrySchema] = []

        market = await self.get_market_status()
        if market.last_error:
            entries.append(
                KnownErrorEntrySchema(
                    source="market_receiver",
                    message=self._sanitize(market.last_error) or "",
                    recorded_at=now,
                )
            )

        storage = await self.get_storage_status()
        if storage.paper_sqlite_quarantined:
            entries.append(
                KnownErrorEntrySchema(
                    source="paper_sqlite",
                    message=self._sanitize(
                        storage.paper_sqlite_quarantine_reason
                        or "SqlitePaperRepository en quarantaine."
                    )
                    or "",
                    recorded_at=now,
                )
            )

        if self._trading_read is not None:
            try:
                snaps = await self._io_runner.run_async(
                    "monitoring.get_recent_errors.snapshots",
                    lambda: self._trading_read.get_global_snapshot(journal_limit=1),
                    timeout_sec=self._read_timeout_sec,
                )
                for env, snap in snaps.items():
                    if not snap.source_ok and snap.error_message:
                        entries.append(
                            KnownErrorEntrySchema(
                                source=f"read_adapter:{env.value.lower()}",
                                message=self._sanitize(snap.error_message) or "",
                                recorded_at=snap.updated_at,
                            )
                        )
            except Exception:
                pass

        if self._extra_errors_getter is not None:
            for src, raw_msg in self._extra_errors_getter():
                if raw_msg:
                    entries.append(
                        KnownErrorEntrySchema(
                            source=str(src),
                            message=self._sanitize(str(raw_msg)) or "",
                            recorded_at=now,
                        )
                    )

        return tuple(entries[:bounded_limit])

    async def get_overview(self, *, errors_limit: int = 50) -> MonitoringOverviewSchema:
        engine, market, storage, workers, errors = await asyncio.gather(
            self.get_engine_status(),
            self.get_market_status(),
            self.get_storage_status(),
            self.get_workers_status(),
            self.get_recent_errors(limit=errors_limit),
        )
        return MonitoringOverviewSchema(
            engine=engine,
            market=market,
            storage=storage,
            workers=workers,
            recent_errors=errors,
            timestamp=_utc_now(),
        )
