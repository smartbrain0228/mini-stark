"""
api/schemas/journal.py

Schémas Pydantic v2 pour le journal historique centralisé (Lot E6.2).
Miroir 1:1 des DTO de `core/journal_query_service.py` (`JournalFilter`, `JournalEntryDTO`,
`JournalPaginationDTO`, `JournalQueryDTO`).
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any, Optional

from pydantic import Field, field_validator, model_validator

from core.journal_query_service import (
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    VALID_PNL_SOURCES,
    VALID_RESULTS,
    VALID_SORT_DIRECTIONS,
    VALID_SORT_FIELDS,
    VALID_TRADING_MODES,
    JournalFilter,
)

from .common import (
    DecimalStr,
    OptionalDecimalStr,
    OptionalUtcDatetime,
    StarkApiBaseSchema,
    UtcDatetime,
)


class JournalFilterSchema(StarkApiBaseSchema):
    trading_mode: Optional[str] = None
    trading_modes: Optional[tuple[str, ...]] = None
    slot_id: Optional[str] = None
    symbol: Optional[str] = None
    strategy: Optional[str] = None
    side: Optional[str] = None
    result: Optional[str] = None
    exit_reason: Optional[str] = None
    pnl_source: Optional[str] = None
    exchange: Optional[str] = None
    market_type: Optional[str] = None
    date_from: OptionalUtcDatetime = None
    date_to: OptionalUtcDatetime = None
    min_net_pnl: OptionalDecimalStr = None
    max_net_pnl: OptionalDecimalStr = None
    sort_by: str = "closed_at"
    sort_direction: str = "desc"
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE)
    cursor: Optional[str] = None
    cursor_closed_at: OptionalUtcDatetime = None
    cursor_source_trade_id: Optional[str] = None
    synced_up_to: OptionalUtcDatetime = None

    @field_validator("trading_mode", mode="before")
    @classmethod
    def _validate_trading_mode(cls, v: Any) -> Optional[str]:
        if v is None or str(v).strip() == "":
            return None
        cleaned = str(v).strip().lower()
        if cleaned not in VALID_TRADING_MODES:
            raise ValueError(f"trading_mode invalide '{v}'. Attendu : {VALID_TRADING_MODES}")
        return cleaned

    @field_validator("trading_modes", mode="before")
    @classmethod
    def _validate_trading_modes(cls, v: Any) -> Optional[tuple[str, ...]]:
        if v is None:
            return None
        if isinstance(v, str):
            items = [x.strip() for x in v.split(",") if x.strip()]
        else:
            items = [str(x).strip() for x in v if str(x).strip()]
        if not items:
            return None
        out: list[str] = []
        for item in items:
            cleaned = item.lower()
            if cleaned not in VALID_TRADING_MODES:
                raise ValueError(f"trading_mode invalide '{item}'. Attendu : {VALID_TRADING_MODES}")
            if cleaned not in out:
                out.append(cleaned)
        return tuple(out)

    @field_validator("result", mode="before")
    @classmethod
    def _validate_result(cls, v: Any) -> Optional[str]:
        if v is None or str(v).strip() == "":
            return None
        cleaned = str(v).strip().upper()
        if cleaned not in VALID_RESULTS:
            raise ValueError(f"result invalide '{v}'. Attendu : {VALID_RESULTS}")
        return cleaned

    @field_validator("pnl_source", mode="before")
    @classmethod
    def _validate_pnl_source(cls, v: Any) -> Optional[str]:
        if v is None or str(v).strip() == "":
            return None
        cleaned = str(v).strip().upper()
        if cleaned not in VALID_PNL_SOURCES:
            raise ValueError(f"pnl_source invalide '{v}'. Attendu : {VALID_PNL_SOURCES}")
        return cleaned

    @field_validator("sort_by", mode="before")
    @classmethod
    def _validate_sort_by(cls, v: Any) -> str:
        cleaned = str(v or "closed_at").strip().lower()
        if cleaned not in VALID_SORT_FIELDS:
            raise ValueError(f"sort_by invalide '{v}'. Attendu : {VALID_SORT_FIELDS}")
        return cleaned

    @field_validator("sort_direction", mode="before")
    @classmethod
    def _validate_sort_direction(cls, v: Any) -> str:
        cleaned = str(v or "desc").strip().lower()
        if cleaned not in VALID_SORT_DIRECTIONS:
            raise ValueError(f"sort_direction invalide '{v}'. Attendu : {VALID_SORT_DIRECTIONS}")
        return cleaned

    @model_validator(mode="after")
    def _validate_ranges(self) -> JournalFilterSchema:
        if (
            self.date_from is not None
            and self.date_to is not None
            and isinstance(self.date_from, datetime)
            and isinstance(self.date_to, datetime)
            and self.date_from > self.date_to
        ):
            raise ValueError("date_from ne peut pas être postérieure à date_to.")
        if (
            self.min_net_pnl is not None
            and self.max_net_pnl is not None
            and Decimal(str(self.min_net_pnl)) > Decimal(str(self.max_net_pnl))
        ):
            raise ValueError("min_net_pnl ne peut pas être supérieur à max_net_pnl.")
        return self

    def to_domain_filter(self) -> JournalFilter:
        return JournalFilter(
            trading_mode=self.trading_mode,
            trading_modes=self.trading_modes,
            slot_id=self.slot_id,
            symbol=self.symbol,
            strategy=self.strategy,
            side=self.side,
            result=self.result,
            exit_reason=self.exit_reason,
            pnl_source=self.pnl_source,
            exchange=self.exchange,
            market_type=self.market_type,
            date_from=self.date_from,
            date_to=self.date_to,
            min_net_pnl=self.min_net_pnl,
            max_net_pnl=self.max_net_pnl,
            sort_by=self.sort_by,
            sort_direction=self.sort_direction,
            page=self.page,
            page_size=self.page_size,
            cursor=self.cursor,
            cursor_closed_at=self.cursor_closed_at,
            cursor_source_trade_id=self.cursor_source_trade_id,
            synced_up_to=self.synced_up_to,
        ).normalized()


class JournalEntrySchema(StarkApiBaseSchema):
    trading_mode: str
    source_trade_id: str
    slot_id: Optional[str] = None
    exchange: str
    market_type: str
    symbol: str
    side: str
    strategy: Optional[str] = None
    entry_price: DecimalStr
    exit_price: OptionalDecimalStr = None
    quantity: DecimalStr
    leverage: OptionalDecimalStr = None
    initial_stop_loss: OptionalDecimalStr = None
    final_stop_loss: OptionalDecimalStr = None
    take_profit: OptionalDecimalStr = None
    entry_fee: OptionalDecimalStr = None
    exit_fee: OptionalDecimalStr = None
    fees: OptionalDecimalStr = None
    gross_pnl: OptionalDecimalStr = None
    net_pnl: OptionalDecimalStr = None
    pnl_percent: OptionalDecimalStr = None
    roe_percent: OptionalDecimalStr = None
    risk_reward: OptionalDecimalStr = None
    exit_reason: Optional[str] = None
    pnl_source: str
    result: Optional[str] = None
    opened_at: OptionalUtcDatetime = None
    closed_at: OptionalUtcDatetime = None
    trade_duration_sec: Optional[int] = None
    exchange_order_id: Optional[str] = None
    exchange_close_order_id: Optional[str] = None
    exchange_position_id: Optional[str] = None
    client_trade_uid: Optional[str] = None
    synced_to_supabase: bool = True
    synced_at: OptionalUtcDatetime = None
    data_origin: str = "supabase"


class JournalPaginationSchema(StarkApiBaseSchema):
    page: int
    page_size: int
    total_count: int
    total_pages: int
    has_next: bool
    has_previous: bool
    next_cursor: Optional[str] = None
    synced_up_to: OptionalUtcDatetime = None


class JournalQueryResponseSchema(StarkApiBaseSchema):
    items: tuple[JournalEntrySchema, ...]
    pagination: JournalPaginationSchema
    applied_filter: JournalFilterSchema
    source_ok: bool
    is_partial: bool
    data_sources: tuple[str, ...]
    unsynced_local_count: int = 0
    error_message: Optional[str] = None
    generated_at: UtcDatetime
