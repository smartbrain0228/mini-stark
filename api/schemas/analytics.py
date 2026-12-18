"""
api/schemas/analytics.py

Schémas Pydantic v2 pour les statistiques et performances analytiques (Lot E6.2).
Miroir 1:1 des DTO analytiques de `core/journal_query_service.py` (`JournalStatisticsDTO`,
`JournalPerformanceDTO`, `CumulativePnlPointDTO`).
"""

from __future__ import annotations

from typing import Optional

from .common import (
    DecimalStr,
    OptionalDecimalStr,
    StarkApiBaseSchema,
    UtcDatetime,
)


class JournalStatisticsSchema(StarkApiBaseSchema):
    total_trades: int
    winning_trades: int
    losing_trades: int
    breakeven_trades: int
    unclassified_trades: int
    win_rate_pct: OptionalDecimalStr = None
    gross_pnl_total: OptionalDecimalStr = None
    net_pnl_total: OptionalDecimalStr = None
    total_fees: OptionalDecimalStr = None
    average_win: OptionalDecimalStr = None
    average_loss: OptionalDecimalStr = None
    profit_factor: OptionalDecimalStr = None
    expectancy_net: OptionalDecimalStr = None
    best_trade_pnl: OptionalDecimalStr = None
    worst_trade_pnl: OptionalDecimalStr = None
    max_drawdown_pnl: OptionalDecimalStr = None
    average_roe_pct: OptionalDecimalStr = None
    average_risk_reward: OptionalDecimalStr = None
    average_duration_sec: OptionalDecimalStr = None
    max_win_streak: int
    max_loss_streak: int
    current_streak: int
    confirmed_count: int
    paper_simulated_count: int
    estimated_gross_count: int
    incomplete_count: int
    missing_net_pnl_count: int
    missing_fees_count: int
    is_complete: bool
    source_ok: bool
    is_partial: bool
    error_message: Optional[str] = None
    generated_at: UtcDatetime


class JournalPerformanceSchema(StarkApiBaseSchema):
    group_by: str
    group_key: str
    statistics: JournalStatisticsSchema


class CumulativePnlPointSchema(StarkApiBaseSchema):
    index: int
    trading_mode: str
    source_trade_id: str
    symbol: str
    closed_at: UtcDatetime
    trade_net_pnl: DecimalStr
    cumulative_net_pnl: DecimalStr
    peak_cumulative_net_pnl: DecimalStr
    drawdown_pnl: DecimalStr
    pnl_source: str


class EnvironmentComparisonResponseSchema(StarkApiBaseSchema):
    environments: dict[str, JournalStatisticsSchema]
    generated_at: UtcDatetime
