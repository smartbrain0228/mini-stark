"""
api/routers/dashboard.py

Routes READ-ONLY du Dashboard opérationnel (`/api/v1/dashboard/*`) — Lot E6.3.
Toutes les routes exigent un Bearer token valide (`require_bearer_session`).
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, Path, Query

from api.container import ApiRuntimeContainer
from api.dependencies import get_container, require_bearer_session
from api.schemas.dashboard import (
    AccountSummarySchema,
    DashboardOverviewSchema,
    EnvironmentSnapshotSchema,
    OperationalJournalEntrySchema,
    OrderSchema,
    PositionSchema,
    SlotOverviewSchema,
)

router = APIRouter(
    prefix="/api/v1/dashboard",
    tags=["dashboard"],
    dependencies=[Depends(require_bearer_session)],
)


@router.get("/overview", response_model=DashboardOverviewSchema)
async def get_dashboard_overview(
    journal_limit: int = Query(default=10, ge=1, le=100),
    container: ApiRuntimeContainer = Depends(get_container),
) -> DashboardOverviewSchema:
    return await container.dashboard.get_overview(journal_limit=journal_limit)


@router.get("/environments/{env}", response_model=EnvironmentSnapshotSchema)
async def get_environment_snapshot(
    env: str = Path(..., description="Environnement : paper, demo ou live"),
    journal_limit: int = Query(default=20, ge=1, le=200),
    container: ApiRuntimeContainer = Depends(get_container),
) -> EnvironmentSnapshotSchema:
    return await container.dashboard.get_environment_snapshot(
        env,
        journal_limit=journal_limit,
    )


@router.get("/balances", response_model=tuple[AccountSummarySchema, ...])
async def get_dashboard_balances(
    environment: Optional[str] = Query(default=None),
    container: ApiRuntimeContainer = Depends(get_container),
) -> tuple[AccountSummarySchema, ...]:
    return await container.dashboard.get_balances(environment=environment)


@router.get("/slots", response_model=tuple[SlotOverviewSchema, ...])
async def get_dashboard_slots(
    environment: Optional[str] = Query(default=None),
    container: ApiRuntimeContainer = Depends(get_container),
) -> tuple[SlotOverviewSchema, ...]:
    return await container.dashboard.get_slots(environment=environment)


@router.get("/positions/open", response_model=tuple[PositionSchema, ...])
async def get_open_positions(
    environment: Optional[str] = Query(default=None),
    symbol: Optional[str] = Query(default=None),
    slot_id: Optional[str] = Query(default=None),
    container: ApiRuntimeContainer = Depends(get_container),
) -> tuple[PositionSchema, ...]:
    return await container.dashboard.get_open_positions(
        environment=environment,
        symbol=symbol,
        slot_id=slot_id,
    )


@router.get("/orders/pending", response_model=tuple[OrderSchema, ...])
async def get_pending_orders(
    environment: Optional[str] = Query(default=None),
    slot_id: Optional[str] = Query(default=None),
    container: ApiRuntimeContainer = Depends(get_container),
) -> tuple[OrderSchema, ...]:
    return await container.dashboard.get_pending_orders(
        environment=environment,
        slot_id=slot_id,
    )


@router.get("/trades/recent", response_model=tuple[OperationalJournalEntrySchema, ...])
async def get_recent_trades(
    environment: Optional[str] = Query(default=None),
    limit: int = Query(default=20, ge=1, le=100),
    container: ApiRuntimeContainer = Depends(get_container),
) -> tuple[OperationalJournalEntrySchema, ...]:
    return await container.dashboard.get_recent_closed_trades(
        environment=environment,
        limit=limit,
    )
