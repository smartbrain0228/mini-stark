"""
api/schemas/dashboard.py

Schémas Pydantic v2 pour le Dashboard opérationnel (Lot E6.2).
Miroir fidèle des DTO immuables de `core/read_service.py` (`TradingReadService`).
- Sérialisation de tous les `Decimal` en chaînes exactes (`DecimalStr` / `OptionalDecimalStr`).
- Conservation stricte de `None` (`null` en JSON).
- Dates normalisées en UTC (`UtcDatetime` / `OptionalUtcDatetime`).
"""

from __future__ import annotations

from typing import Any, Optional

from pydantic import field_validator

from .common import (
    DecimalStr,
    OptionalDecimalStr,
    OptionalUtcDatetime,
    StarkApiBaseSchema,
    UtcDatetime,
)


def _normalize_env_str(v: Any) -> str:
    if hasattr(v, "value"):
        return str(v.value).strip().lower()
    return str(v or "").strip().lower()


class AccountSummarySchema(StarkApiBaseSchema):
    environment: str
    initial_balance: OptionalDecimalStr = None
    total_balance: OptionalDecimalStr = None
    available_balance: OptionalDecimalStr = None
    reserved_margin: OptionalDecimalStr = None
    realized_pnl: OptionalDecimalStr = None
    unrealized_pnl: OptionalDecimalStr = None
    total_fees: OptionalDecimalStr = None
    equity: OptionalDecimalStr = None
    source_ok: bool
    updated_at: UtcDatetime
    error_message: Optional[str] = None
    is_quarantined: bool = False
    is_incomplete: bool = False
    incomplete_fields: tuple[str, ...] = ()

    @field_validator("environment", mode="before")
    @classmethod
    def _clean_env(cls, v: Any) -> str:
        return _normalize_env_str(v)


class SlotOverviewSchema(StarkApiBaseSchema):
    slot_id: str
    environment: str
    state: str
    symbol: Optional[str] = None
    strategy: Optional[str] = None
    execution_mode: Optional[str] = None
    capital_max: OptionalDecimalStr = None
    open_positions_count: int
    pending_orders_count: int

    @field_validator("environment", mode="before")
    @classmethod
    def _clean_env(cls, v: Any) -> str:
        return _normalize_env_str(v)


class OrderSchema(StarkApiBaseSchema):
    order_id: str
    slot_id: str
    environment: str
    symbol: str
    side: str
    status: str
    requested_price: OptionalDecimalStr = None
    filled_price: OptionalDecimalStr = None
    quantity: DecimalStr
    leverage: int
    stop_loss: OptionalDecimalStr = None
    take_profit: OptionalDecimalStr = None
    created_at: UtcDatetime

    @field_validator("environment", mode="before")
    @classmethod
    def _clean_env(cls, v: Any) -> str:
        return _normalize_env_str(v)


class PositionSchema(StarkApiBaseSchema):
    position_id: str
    trade_id: str
    slot_id: str
    environment: str
    exchange: str
    symbol: str
    side: str
    entry_price: DecimalStr
    mark_price: OptionalDecimalStr = None
    quantity: DecimalStr
    leverage: int
    margin: OptionalDecimalStr = None
    stop_loss: DecimalStr
    take_profit: DecimalStr
    unrealized_pnl: OptionalDecimalStr = None
    fees: OptionalDecimalStr = None
    opened_at: OptionalUtcDatetime = None
    is_price_stale: bool = False
    incomplete_fields: tuple[str, ...] = ()

    @field_validator("environment", mode="before")
    @classmethod
    def _clean_env(cls, v: Any) -> str:
        return _normalize_env_str(v)


class OperationalJournalEntrySchema(StarkApiBaseSchema):
    trade_id: str
    slot_id: str
    environment: str
    exchange: str
    symbol: str
    side: str
    entry_price: DecimalStr
    exit_price: OptionalDecimalStr = None
    quantity: DecimalStr
    fees: OptionalDecimalStr = None
    gross_pnl: OptionalDecimalStr = None
    net_pnl: OptionalDecimalStr = None
    opened_at: OptionalUtcDatetime = None
    closed_at: OptionalUtcDatetime = None
    trade_duration_sec: Optional[float] = None
    exit_reason: Optional[str] = None
    result: Optional[str] = None
    strategy: Optional[str] = None
    leverage: Optional[int] = None
    incomplete_fields: tuple[str, ...] = ()

    @field_validator("environment", mode="before")
    @classmethod
    def _clean_env(cls, v: Any) -> str:
        return _normalize_env_str(v)


class EnvironmentSnapshotSchema(StarkApiBaseSchema):
    environment: str
    summary: AccountSummarySchema
    slots: tuple[SlotOverviewSchema, ...]
    pending_orders: tuple[OrderSchema, ...]
    open_positions: tuple[PositionSchema, ...]
    closed_journal: tuple[OperationalJournalEntrySchema, ...]
    source_ok: bool
    updated_at: UtcDatetime
    error_message: Optional[str] = None

    @field_validator("environment", mode="before")
    @classmethod
    def _clean_env(cls, v: Any) -> str:
        return _normalize_env_str(v)


class DashboardOverviewSchema(StarkApiBaseSchema):
    active_environment: str
    environments: dict[str, EnvironmentSnapshotSchema]
    total_open_positions_count: int
    total_pending_orders_count: int
    all_sources_ok: bool
    generated_at: UtcDatetime
