"""
api/routers/analytics.py

Routes READ-ONLY d'analytique et statistiques financières (`/api/v1/analytics/*`) — Lot E6.3.
Toutes les routes exigent un Bearer token valide (`require_bearer_session`).
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from api.container import ApiRuntimeContainer
from api.dependencies import get_container, parse_journal_filter, require_bearer_session
from api.schemas.analytics import (
    CumulativePnlPointSchema,
    EnvironmentComparisonResponseSchema,
    JournalPerformanceSchema,
    JournalStatisticsSchema,
)
from api.schemas.journal import JournalFilterSchema

router = APIRouter(
    prefix="/api/v1/analytics",
    tags=["analytics"],
    dependencies=[Depends(require_bearer_session)],
)


@router.get("/summary", response_model=JournalStatisticsSchema)
async def get_analytics_summary(
    journal_filter: JournalFilterSchema = Depends(parse_journal_filter),
    container: ApiRuntimeContainer = Depends(get_container),
) -> JournalStatisticsSchema:
    return await container.journal.get_statistics(journal_filter)


@router.get("/performance", response_model=tuple[JournalPerformanceSchema, ...])
async def get_analytics_performance(
    group_by: str = Query(
        default="strategy",
        description="Catégorie d'agrégation : strategy, symbol, environment, slot, exit_reason, day, week, month",
    ),
    journal_filter: JournalFilterSchema = Depends(parse_journal_filter),
    container: ApiRuntimeContainer = Depends(get_container),
) -> tuple[JournalPerformanceSchema, ...]:
    return await container.journal.get_performance_by_category(
        group_by=group_by,
        journal_filter=journal_filter,
    )


@router.get("/equity-curve", response_model=tuple[CumulativePnlPointSchema, ...])
async def get_analytics_equity_curve(
    journal_filter: JournalFilterSchema = Depends(parse_journal_filter),
    container: ApiRuntimeContainer = Depends(get_container),
) -> tuple[CumulativePnlPointSchema, ...]:
    return await container.journal.get_equity_and_drawdown_curve(journal_filter)


@router.get("/environments/compare", response_model=EnvironmentComparisonResponseSchema)
async def compare_analytics_environments(
    journal_filter: JournalFilterSchema = Depends(parse_journal_filter),
    container: ApiRuntimeContainer = Depends(get_container),
) -> EnvironmentComparisonResponseSchema:
    return await container.journal.compare_environments(journal_filter)
