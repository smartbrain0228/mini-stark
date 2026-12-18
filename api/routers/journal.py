"""
api/routers/journal.py

Routes READ-ONLY du journal historique centralisé (`/api/v1/journal/*`) — Lot E6.3.
Toutes les routes exigent un Bearer token valide (`require_bearer_session`).
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, Path, Query

from api.container import ApiRuntimeContainer
from api.dependencies import get_container, parse_journal_filter, require_bearer_session
from api.schemas.journal import (
    JournalEntrySchema,
    JournalFilterSchema,
    JournalQueryResponseSchema,
)

router = APIRouter(
    prefix="/api/v1/journal",
    tags=["journal"],
    dependencies=[Depends(require_bearer_session)],
)


@router.get("/trades", response_model=JournalQueryResponseSchema)
async def list_journal_trades(
    journal_filter: JournalFilterSchema = Depends(parse_journal_filter),
    container: ApiRuntimeContainer = Depends(get_container),
) -> JournalQueryResponseSchema:
    return await container.journal.query_trades(journal_filter)


@router.get("/trades/{trade_id}", response_model=JournalEntrySchema)
async def get_journal_trade_by_id(
    trade_id: str = Path(..., min_length=1),
    trading_mode: Optional[str] = Query(default=None),
    environment: Optional[str] = Query(default=None),
    container: ApiRuntimeContainer = Depends(get_container),
) -> JournalEntrySchema:
    effective_mode = trading_mode if trading_mode is not None else environment
    return await container.journal.get_trade_detail(
        source_trade_id=trade_id,
        trading_mode=effective_mode,
    )


@router.get("/trades/{trading_mode}/{source_trade_id}", response_model=JournalEntrySchema)
async def get_journal_trade_by_mode_and_id(
    trading_mode: str = Path(..., min_length=1),
    source_trade_id: str = Path(..., min_length=1),
    container: ApiRuntimeContainer = Depends(get_container),
) -> JournalEntrySchema:
    return await container.journal.get_trade_detail(
        source_trade_id=source_trade_id,
        trading_mode=trading_mode,
    )
