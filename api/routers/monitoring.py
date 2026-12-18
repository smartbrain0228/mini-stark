"""
api/routers/monitoring.py

Routes READ-ONLY de supervision et d'observabilité système (`/api/v1/monitoring/*`) — Lot E6.3.
Toutes les routes exigent un Bearer token valide (`require_bearer_session`).
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from api.container import ApiRuntimeContainer
from api.dependencies import get_container, require_bearer_session
from api.schemas.monitoring import (
    KnownErrorEntrySchema,
    MarketReceiverStatusSchema,
    MonitoringOverviewSchema,
    StorageStatusSchema,
    SyncWorkersStatusSchema,
)

router = APIRouter(
    prefix="/api/v1/monitoring",
    tags=["monitoring"],
    dependencies=[Depends(require_bearer_session)],
)


@router.get("/status", response_model=MonitoringOverviewSchema)
async def get_monitoring_status(
    errors_limit: int = Query(default=50, ge=1, le=200),
    container: ApiRuntimeContainer = Depends(get_container),
) -> MonitoringOverviewSchema:
    return await container.monitoring.get_overview(errors_limit=errors_limit)


@router.get("/market", response_model=MarketReceiverStatusSchema)
async def get_monitoring_market(
    container: ApiRuntimeContainer = Depends(get_container),
) -> MarketReceiverStatusSchema:
    return await container.monitoring.get_market_status()


@router.get("/storage", response_model=StorageStatusSchema)
async def get_monitoring_storage(
    container: ApiRuntimeContainer = Depends(get_container),
) -> StorageStatusSchema:
    return await container.monitoring.get_storage_status()


@router.get("/workers", response_model=SyncWorkersStatusSchema)
async def get_monitoring_workers(
    container: ApiRuntimeContainer = Depends(get_container),
) -> SyncWorkersStatusSchema:
    return await container.monitoring.get_workers_status()


@router.get("/errors", response_model=tuple[KnownErrorEntrySchema, ...])
async def get_monitoring_errors(
    limit: int = Query(default=50, ge=1, le=200),
    container: ApiRuntimeContainer = Depends(get_container),
) -> tuple[KnownErrorEntrySchema, ...]:
    return await container.monitoring.get_recent_errors(limit=limit)
