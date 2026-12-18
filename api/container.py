"""
api/container.py

Conteneur d'accès strictement READ-ONLY aux services de Stark (Lots E6.2 & E6.2.1).
- Expose exclusivement `DashboardApiService`, `JournalApiService`, `MonitoringReadService`,
  `BoundedThreadedIoRunner`, `ApiSecuritySettings` et les `SlidingWindowRateLimiter` (auth / api).
- N'expose jamais `ExecutionEngine`, `PaperExecutionEngine`, `OrderManager`, `RiskManager`,
  ni les méthodes d'écriture de `SlotOrchestrator`.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable, Optional

from config import settings as app_settings
from config.trading_mode import TradingEnvironment
from core.journal_query_service import JournalQueryService, JournalRepository
from core.read_service import TradingReadService

from api.security import ApiSecuritySettings, SlidingWindowRateLimiter
from api.services import (
    BoundedThreadedIoRunner,
    DashboardApiService,
    JournalApiService,
    MonitoringReadService,
)


class ApiRuntimeContainer:
    """
    Façade de dépendances en lecture seule pour l'API FastAPI de Stark.
    Partage un `BoundedThreadedIoRunner` unique (`FASTAPI_MAX_CONCURRENT_IO_READS`) entre
    les services pour plafonner le nombre réel d'opérations synchrones actives en thread,
    y compris après expiration du délai HTTP d'un appelant.
    """

    def __init__(
        self,
        *,
        dashboard_service: DashboardApiService,
        journal_service: JournalApiService,
        monitoring_service: MonitoringReadService,
        io_runner: Optional[BoundedThreadedIoRunner] = None,
        security: Optional[ApiSecuritySettings] = None,
        auth_rate_limiter: Optional[SlidingWindowRateLimiter] = None,
        api_rate_limiter: Optional[SlidingWindowRateLimiter] = None,
    ) -> None:
        sec = security if security is not None else ApiSecuritySettings.from_env()
        self._security = sec
        self._dashboard_service = dashboard_service
        self._journal_service = journal_service
        self._monitoring_service = monitoring_service
        self._io_runner = io_runner if io_runner is not None else journal_service.io_runner
        self._auth_rate_limiter = (
            auth_rate_limiter
            if auth_rate_limiter is not None
            else SlidingWindowRateLimiter(
                max_requests=sec.auth_rate_limit_max,
                window_sec=sec.auth_rate_limit_window_sec,
            )
        )
        self._api_rate_limiter = (
            api_rate_limiter
            if api_rate_limiter is not None
            else SlidingWindowRateLimiter(
                max_requests=sec.api_rate_limit_max,
                window_sec=sec.api_rate_limit_window_sec,
            )
        )

    @property
    def security(self) -> ApiSecuritySettings:
        return self._security

    @property
    def dashboard(self) -> DashboardApiService:
        return self._dashboard_service

    @property
    def journal(self) -> JournalApiService:
        return self._journal_service

    @property
    def monitoring(self) -> MonitoringReadService:
        return self._monitoring_service

    @property
    def io_runner(self) -> BoundedThreadedIoRunner:
        return self._io_runner

    @property
    def auth_rate_limiter(self) -> SlidingWindowRateLimiter:
        return self._auth_rate_limiter

    @property
    def api_rate_limiter(self) -> SlidingWindowRateLimiter:
        return self._api_rate_limiter

    async def aclose(self, *, wait_timeout_sec: float = 2.0) -> None:
        """Ferme proprement le pool de threads I/O dédié du conteneur."""
        await self._io_runner.aclose(wait_timeout_sec=wait_timeout_sec)

    @classmethod
    def build(
        cls,
        *,
        trading_read_service: Optional[TradingReadService] = None,
        journal_query_service: Optional[JournalQueryService] = None,
        supabase_client: Optional[Any] = None,
        supabase_manager: Optional[Any] = None,
        paper_sqlite_repo: Optional[Any] = None,
        paper_sync_worker: Optional[Any] = None,
        exchange_outbox_repo: Optional[Any] = None,
        exchange_sync_worker: Optional[Any] = None,
        market_data_client: Optional[Any] = None,
        spot_ws: Optional[Any] = None,
        futures_ws: Optional[Any] = None,
        active_environment: Optional[TradingEnvironment | str] = None,
        market_data_provider: Optional[str] = None,
        started_at: Optional[datetime] = None,
        security: Optional[ApiSecuritySettings] = None,
        dashboard_cache_ttl_sec: Optional[float] = None,
        read_timeout_sec: Optional[float] = None,
        max_concurrent_io_reads: Optional[int] = None,
        max_waiting_io_reads: Optional[int] = None,
        extra_errors_getter: Optional[Callable[[], list[tuple[str, str]]]] = None,
    ) -> ApiRuntimeContainer:
        sec = security if security is not None else ApiSecuritySettings.from_env()
        effective_timeout = (
            float(read_timeout_sec)
            if read_timeout_sec is not None
            else sec.read_timeout_sec
        )
        effective_max_conc = max(
            1,
            int(max_concurrent_io_reads)
            if max_concurrent_io_reads is not None
            else sec.max_concurrent_io_reads,
        )
        shared_io_runner = BoundedThreadedIoRunner(
            max_concurrent_reads=effective_max_conc,
            read_timeout_sec=effective_timeout,
            max_waiting_reads=max_waiting_io_reads,
        )

        read_svc = (
            trading_read_service
            if trading_read_service is not None
            else TradingReadService()
        )

        if journal_query_service is None:
            resolved_sb = supabase_client if supabase_client is not None else supabase_manager
            j_repo = JournalRepository(
                supabase_client=resolved_sb,
                paper_sqlite_repo=paper_sqlite_repo,
                sqlite_timeout_sec=min(5.0, effective_timeout),
                network_timeout_sec=effective_timeout,
            )
            journal_query_service = JournalQueryService(j_repo)

        dashboard_api = DashboardApiService(
            trading_read_service=read_svc,
            active_environment=active_environment,
            cache_ttl_sec=dashboard_cache_ttl_sec,
            read_timeout_sec=effective_timeout,
            max_concurrent_reads=effective_max_conc,
            io_runner=shared_io_runner,
            security=sec,
        )
        journal_api = JournalApiService(
            journal_query_service=journal_query_service,
            read_timeout_sec=effective_timeout,
            max_concurrent_reads=effective_max_conc,
            io_runner=shared_io_runner,
            security=sec,
        )
        monitoring_api = MonitoringReadService(
            started_at=started_at or datetime.now(timezone.utc),
            active_environment=(
                active_environment.value
                if isinstance(active_environment, TradingEnvironment)
                else (str(active_environment) if active_environment is not None else None)
            ),
            market_data_provider=market_data_provider or app_settings.MARKET_DATA_PROVIDER,
            trading_read_service=read_svc,
            market_data_client=market_data_client,
            spot_ws=spot_ws,
            futures_ws=futures_ws,
            supabase_manager=(
                supabase_manager if supabase_manager is not None else supabase_client
            ),
            paper_sqlite_repo=paper_sqlite_repo,
            paper_sync_worker=paper_sync_worker,
            exchange_outbox_repo=exchange_outbox_repo,
            exchange_sync_worker=exchange_sync_worker,
            read_timeout_sec=effective_timeout,
            max_concurrent_reads=effective_max_conc,
            io_runner=shared_io_runner,
            security=sec,
            extra_errors_getter=extra_errors_getter,
        )

        return cls(
            dashboard_service=dashboard_api,
            journal_service=journal_api,
            monitoring_service=monitoring_api,
            io_runner=shared_io_runner,
            security=sec,
        )
