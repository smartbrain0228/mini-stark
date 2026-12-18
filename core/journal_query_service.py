from __future__ import annotations

import inspect
import logging
from pathlib import Path
import sqlite3
import time
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Mapping, Optional

logger = logging.getLogger(__name__)

VALID_TRADING_MODES: tuple[str, ...] = ("paper", "demo", "live")
VALID_PNL_SOURCES: tuple[str, ...] = (
    "EXCHANGE_CONFIRMED",
    "PAPER_SIMULATED",
    "ESTIMATED_GROSS",
    "INCOMPLETE",
)
VALID_RESULTS: tuple[str, ...] = ("WIN", "LOSS", "BREAKEVEN")
VALID_SORT_FIELDS: tuple[str, ...] = (
    "closed_at",
    "opened_at",
    "net_pnl",
    "gross_pnl",
    "roe_percent",
    "trade_duration_sec",
    "symbol",
    "strategy",
)
VALID_SORT_DIRECTIONS: tuple[str, ...] = ("asc", "desc")
VALID_GROUP_BY: tuple[str, ...] = (
    "strategy",
    "symbol",
    "trading_mode",
    "environment",
    "slot_id",
    "slot",
    "exit_reason",
    "day",
    "week",
    "month",
    "period",
)

DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 200
DEFAULT_MAX_SCAN_ROWS = 5000


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _ensure_utc(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError:
            return None
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    return None


def _to_decimal(value: Any) -> Optional[Decimal]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value
    try:
        raw = str(value).strip()
        if not raw or raw.lower() in ("none", "null", "nan"):
            return None
        return Decimal(raw)
    except (InvalidOperation, ValueError, TypeError):
        return None


def _to_int(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    try:
        dec = _to_decimal(value)
        if dec is None:
            return None
        return int(dec)
    except (ValueError, TypeError):
        return None


def _normalize_mode(mode: Optional[str]) -> Optional[str]:
    if mode is None:
        return None
    cleaned = str(mode).strip().lower()
    if not cleaned:
        return None
    if cleaned not in VALID_TRADING_MODES:
        raise ValueError(
            f"Unsupported trading_mode '{mode}'. Expected one of {VALID_TRADING_MODES}."
        )
    return cleaned


def _encode_cursor(closed_at: Optional[datetime], source_trade_id: str) -> Optional[str]:
    if closed_at is None or not source_trade_id:
        return None
    return f"{_ensure_utc(closed_at).isoformat()}|{source_trade_id}"


def _decode_cursor(cursor: Optional[str]) -> tuple[Optional[datetime], Optional[str]]:
    if not cursor or not isinstance(cursor, str) or "|" not in cursor:
        return None, None
    ts_part, trade_id_part = cursor.split("|", 1)
    dt = _ensure_utc(ts_part)
    tid = trade_id_part.strip()
    if dt is None or not tid:
        return None, None
    return dt, tid


# ---------------------------------------------------------------------------
# Frozen DTOs (Lot E5-C)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class JournalFilter:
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
    date_from: Optional[datetime] = None
    date_to: Optional[datetime] = None
    min_net_pnl: Optional[Decimal] = None
    max_net_pnl: Optional[Decimal] = None
    sort_by: str = "closed_at"
    sort_direction: str = "desc"
    page: int = 1
    page_size: int = DEFAULT_PAGE_SIZE
    cursor: Optional[str] = None
    cursor_closed_at: Optional[datetime] = None
    cursor_source_trade_id: Optional[str] = None
    synced_up_to: Optional[datetime] = None

    def normalized(self) -> JournalFilter:
        mode = _normalize_mode(self.trading_mode)
        modes_tuple: Optional[tuple[str, ...]] = None
        if self.trading_modes is not None:
            normalized_list = []
            for m in self.trading_modes:
                nm = _normalize_mode(m)
                if nm and nm not in normalized_list:
                    normalized_list.append(nm)
            modes_tuple = tuple(normalized_list) if normalized_list else None
        elif mode is not None:
            modes_tuple = (mode,)

        sort_by = (self.sort_by or "closed_at").strip().lower()
        if sort_by not in VALID_SORT_FIELDS:
            raise ValueError(
                f"Unsupported sort_by '{self.sort_by}'. Expected one of {VALID_SORT_FIELDS}."
            )

        sort_dir = (self.sort_direction or "desc").strip().lower()
        if sort_dir not in VALID_SORT_DIRECTIONS:
            raise ValueError(
                f"Unsupported sort_direction '{self.sort_direction}'. Expected 'asc' or 'desc'."
            )

        page = max(1, int(self.page or 1))
        raw_page_size = int(self.page_size or DEFAULT_PAGE_SIZE)
        page_size = max(1, min(MAX_PAGE_SIZE, raw_page_size))

        c_closed_at = _ensure_utc(self.cursor_closed_at)
        c_trade_id = (
            str(self.cursor_source_trade_id).strip()
            if self.cursor_source_trade_id
            else None
        )
        if (c_closed_at is None or c_trade_id is None) and self.cursor:
            decoded_dt, decoded_id = _decode_cursor(self.cursor)
            if c_closed_at is None:
                c_closed_at = decoded_dt
            if c_trade_id is None:
                c_trade_id = decoded_id

        return replace(
            self,
            trading_mode=mode,
            trading_modes=modes_tuple,
            slot_id=self.slot_id.strip() if self.slot_id else None,
            symbol=self.symbol.strip().upper() if self.symbol else None,
            strategy=self.strategy.strip() if self.strategy else None,
            side=self.side.strip().upper() if self.side else None,
            result=self.result.strip().upper() if self.result else None,
            exit_reason=self.exit_reason.strip() if self.exit_reason else None,
            pnl_source=self.pnl_source.strip().upper() if self.pnl_source else None,
            exchange=self.exchange.strip().lower() if self.exchange else None,
            market_type=self.market_type.strip().lower() if self.market_type else None,
            date_from=_ensure_utc(self.date_from),
            date_to=_ensure_utc(self.date_to),
            min_net_pnl=_to_decimal(self.min_net_pnl),
            max_net_pnl=_to_decimal(self.max_net_pnl),
            sort_by=sort_by,
            sort_direction=sort_dir,
            page=page,
            page_size=page_size,
            cursor_closed_at=c_closed_at,
            cursor_source_trade_id=c_trade_id,
            synced_up_to=_ensure_utc(self.synced_up_to),
        )

    def target_modes(self) -> tuple[str, ...]:
        norm = self.normalized()
        if norm.trading_modes:
            return norm.trading_modes
        if norm.trading_mode:
            return (norm.trading_mode,)
        return VALID_TRADING_MODES


@dataclass(frozen=True)
class JournalEntryDTO:
    trading_mode: str
    source_trade_id: str
    slot_id: Optional[str]
    exchange: str
    market_type: str
    symbol: str
    side: str
    strategy: Optional[str]
    entry_price: Decimal
    exit_price: Optional[Decimal]
    quantity: Decimal
    leverage: Optional[Decimal]
    initial_stop_loss: Optional[Decimal]
    final_stop_loss: Optional[Decimal]
    take_profit: Optional[Decimal]
    entry_fee: Optional[Decimal]
    exit_fee: Optional[Decimal]
    fees: Optional[Decimal]
    gross_pnl: Optional[Decimal]
    net_pnl: Optional[Decimal]
    pnl_percent: Optional[Decimal]
    roe_percent: Optional[Decimal]
    risk_reward: Optional[Decimal]
    exit_reason: Optional[str]
    pnl_source: str
    result: Optional[str]
    opened_at: Optional[datetime]
    closed_at: Optional[datetime]
    trade_duration_sec: Optional[int]
    exchange_order_id: Optional[str] = None
    exchange_close_order_id: Optional[str] = None
    exchange_position_id: Optional[str] = None
    client_trade_uid: Optional[str] = None
    synced_to_supabase: bool = True
    synced_at: Optional[datetime] = None
    data_origin: str = "supabase"


@dataclass(frozen=True)
class JournalPaginationDTO:
    page: int
    page_size: int
    total_count: int
    total_pages: int
    has_next: bool
    has_previous: bool
    next_cursor: Optional[str] = None
    synced_up_to: Optional[datetime] = None


@dataclass(frozen=True)
class JournalQueryDTO:
    items: tuple[JournalEntryDTO, ...]
    pagination: JournalPaginationDTO
    applied_filter: JournalFilter
    source_ok: bool
    is_partial: bool
    data_sources: tuple[str, ...]
    unsynced_local_count: int = 0
    error_message: Optional[str] = None
    generated_at: datetime = field(default_factory=_utc_now)


@dataclass(frozen=True)
class JournalStatisticsDTO:
    total_trades: int
    winning_trades: int
    losing_trades: int
    breakeven_trades: int
    unclassified_trades: int
    win_rate_pct: Optional[Decimal]
    gross_pnl_total: Optional[Decimal]
    net_pnl_total: Optional[Decimal]
    total_fees: Optional[Decimal]
    average_win: Optional[Decimal]
    average_loss: Optional[Decimal]
    profit_factor: Optional[Decimal]
    expectancy_net: Optional[Decimal]
    best_trade_pnl: Optional[Decimal]
    worst_trade_pnl: Optional[Decimal]
    max_drawdown_pnl: Optional[Decimal]
    average_roe_pct: Optional[Decimal]
    average_risk_reward: Optional[Decimal]
    average_duration_sec: Optional[Decimal]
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
    generated_at: datetime = field(default_factory=_utc_now)


@dataclass(frozen=True)
class JournalPerformanceDTO:
    group_by: str
    group_key: str
    statistics: JournalStatisticsDTO


@dataclass(frozen=True)
class CumulativePnlPointDTO:
    index: int
    trading_mode: str
    source_trade_id: str
    symbol: str
    closed_at: datetime
    trade_net_pnl: Decimal
    cumulative_net_pnl: Decimal
    peak_cumulative_net_pnl: Decimal
    drawdown_pnl: Decimal
    pnl_source: str


# ---------------------------------------------------------------------------
# Row Mapping & Normalization Helpers
# ---------------------------------------------------------------------------


def _infer_result(
    explicit_result: Any,
    net_pnl: Optional[Decimal],
    gross_pnl: Optional[Decimal],
) -> Optional[str]:
    if explicit_result is not None:
        cleaned = str(explicit_result).strip().upper()
        if cleaned in VALID_RESULTS:
            return cleaned
    ref = net_pnl if net_pnl is not None else gross_pnl
    if ref is None:
        return None
    if ref > Decimal("0"):
        return "WIN"
    if ref < Decimal("0"):
        return "LOSS"
    return "BREAKEVEN"


def _compute_pnl_and_roe_pct(
    entry_price: Decimal,
    quantity: Decimal,
    leverage: Optional[Decimal],
    net_pnl: Optional[Decimal],
    gross_pnl: Optional[Decimal],
    raw_pnl_pct: Optional[Decimal],
    raw_roe_pct: Optional[Decimal],
) -> tuple[Optional[Decimal], Optional[Decimal]]:
    pnl_pct = raw_pnl_pct
    roe_pct = raw_roe_pct
    ref_pnl = net_pnl if net_pnl is not None else gross_pnl
    notional = entry_price * quantity
    if pnl_pct is None and ref_pnl is not None and notional > Decimal("0"):
        pnl_pct = (ref_pnl / notional) * Decimal("100")
    if (
        roe_pct is None
        and pnl_pct is not None
        and leverage is not None
        and leverage > Decimal("0")
    ):
        roe_pct = pnl_pct * leverage
    return pnl_pct, roe_pct


def map_supabase_row_to_entry(row: Mapping[str, Any]) -> JournalEntryDTO:
    mode = str(row.get("trading_mode") or "demo").strip().lower()
    source_trade_id = str(row.get("source_trade_id") or row.get("id") or "").strip()
    entry_price = _to_decimal(row.get("entry_price")) or Decimal("0")
    exit_price = _to_decimal(row.get("exit_price"))
    quantity = _to_decimal(row.get("quantity")) or Decimal("0")
    leverage = _to_decimal(row.get("leverage"))

    entry_fee = _to_decimal(row.get("entry_fee"))
    exit_fee = _to_decimal(row.get("exit_fee"))
    fees = _to_decimal(row.get("fees"))
    if fees is None and entry_fee is not None and exit_fee is not None:
        fees = entry_fee + exit_fee

    gross_pnl = _to_decimal(row.get("gross_pnl"))
    net_pnl = _to_decimal(row.get("net_pnl"))

    pnl_pct, roe_pct = _compute_pnl_and_roe_pct(
        entry_price=entry_price,
        quantity=quantity,
        leverage=leverage,
        net_pnl=net_pnl,
        gross_pnl=gross_pnl,
        raw_pnl_pct=_to_decimal(row.get("pnl_percent")),
        raw_roe_pct=_to_decimal(row.get("roe_percent")),
    )

    raw_pnl_source = str(row.get("pnl_source") or "").strip().upper()
    if raw_pnl_source not in VALID_PNL_SOURCES:
        if mode == "paper":
            raw_pnl_source = "PAPER_SIMULATED" if net_pnl is not None else "INCOMPLETE"
        elif net_pnl is not None and fees is not None:
            raw_pnl_source = "EXCHANGE_CONFIRMED"
        elif gross_pnl is not None:
            raw_pnl_source = "ESTIMATED_GROSS"
        else:
            raw_pnl_source = "INCOMPLETE"

    opened_at = _ensure_utc(row.get("opened_at"))
    closed_at = _ensure_utc(row.get("closed_at"))
    duration = _to_int(row.get("trade_duration_sec"))
    if duration is None and opened_at is not None and closed_at is not None:
        duration = max(0, int((closed_at - opened_at).total_seconds()))

    return JournalEntryDTO(
        trading_mode=mode,
        source_trade_id=source_trade_id,
        slot_id=str(row["slot_id"]).strip() if row.get("slot_id") is not None else None,
        exchange=str(row.get("exchange") or "okx").strip().lower(),
        market_type=str(row.get("market_type") or "futures").strip().lower(),
        symbol=str(row.get("symbol") or "").strip().upper(),
        side=str(row.get("side") or "").strip().upper(),
        strategy=str(row["strategy"]).strip() if row.get("strategy") is not None else None,
        entry_price=entry_price,
        exit_price=exit_price,
        quantity=quantity,
        leverage=leverage,
        initial_stop_loss=_to_decimal(row.get("initial_stop_loss")),
        final_stop_loss=_to_decimal(row.get("final_stop_loss")),
        take_profit=_to_decimal(row.get("take_profit")),
        entry_fee=entry_fee,
        exit_fee=exit_fee,
        fees=fees,
        gross_pnl=gross_pnl,
        net_pnl=net_pnl,
        pnl_percent=pnl_pct,
        roe_percent=roe_pct,
        risk_reward=_to_decimal(row.get("risk_reward")),
        exit_reason=str(row["exit_reason"]).strip() if row.get("exit_reason") is not None else None,
        pnl_source=raw_pnl_source,
        result=_infer_result(row.get("result"), net_pnl, gross_pnl),
        opened_at=opened_at,
        closed_at=closed_at,
        trade_duration_sec=duration,
        exchange_order_id=(
            str(row["exchange_order_id"]).strip()
            if row.get("exchange_order_id") is not None
            else None
        ),
        exchange_close_order_id=(
            str(row["exchange_close_order_id"]).strip()
            if row.get("exchange_close_order_id") is not None
            else None
        ),
        exchange_position_id=(
            str(row["exchange_position_id"]).strip()
            if row.get("exchange_position_id") is not None
            else None
        ),
        client_trade_uid=(
            str(row["client_trade_uid"]).strip()
            if row.get("client_trade_uid") is not None
            else None
        ),
        synced_to_supabase=True,
        synced_at=_ensure_utc(row.get("synced_at")),
        data_origin="supabase",
    )


def map_sqlite_paper_row_to_entry(row: Mapping[str, Any]) -> JournalEntryDTO:
    source_trade_id = str(row.get("trade_id") or row.get("source_trade_id") or "").strip()
    entry_price = _to_decimal(row.get("entry_price")) or Decimal("0")
    exit_price = _to_decimal(row.get("exit_price"))
    quantity = _to_decimal(row.get("quantity")) or Decimal("0")
    leverage = _to_decimal(row.get("leverage"))

    entry_fee = _to_decimal(row.get("entry_fee"))
    exit_fee = _to_decimal(row.get("exit_fee"))
    fees = _to_decimal(row.get("total_fees"))
    if fees is None:
        fees = _to_decimal(row.get("fees"))
    if fees is None and entry_fee is not None and exit_fee is not None:
        fees = entry_fee + exit_fee

    gross_pnl = _to_decimal(row.get("gross_pnl"))
    net_pnl = _to_decimal(row.get("net_pnl"))

    pnl_pct, roe_pct = _compute_pnl_and_roe_pct(
        entry_price=entry_price,
        quantity=quantity,
        leverage=leverage,
        net_pnl=net_pnl,
        gross_pnl=gross_pnl,
        raw_pnl_pct=_to_decimal(row.get("pnl_percent")),
        raw_roe_pct=_to_decimal(row.get("roe_percent")),
    )

    raw_pnl_source = str(row.get("pnl_source") or "").strip().upper()
    if raw_pnl_source not in VALID_PNL_SOURCES:
        if net_pnl is not None and fees is not None:
            raw_pnl_source = "PAPER_SIMULATED"
        elif gross_pnl is not None:
            raw_pnl_source = "ESTIMATED_GROSS"
        else:
            raw_pnl_source = "INCOMPLETE"

    opened_at = _ensure_utc(row.get("opened_at"))
    closed_at = _ensure_utc(row.get("closed_at"))
    duration = _to_int(row.get("trade_duration_sec"))
    if duration is None and opened_at is not None and closed_at is not None:
        duration = max(0, int((closed_at - opened_at).total_seconds()))

    synced_flag = bool(int(row.get("synced_to_supabase") or 0))

    return JournalEntryDTO(
        trading_mode="paper",
        source_trade_id=source_trade_id,
        slot_id=str(row["slot_id"]).strip() if row.get("slot_id") is not None else None,
        exchange=str(row.get("exchange") or "okx").strip().lower(),
        market_type=str(row.get("market_type") or "futures").strip().lower(),
        symbol=str(row.get("symbol") or "").strip().upper(),
        side=str(row.get("side") or "").strip().upper(),
        strategy=str(row["strategy"]).strip() if row.get("strategy") is not None else None,
        entry_price=entry_price,
        exit_price=exit_price,
        quantity=quantity,
        leverage=leverage,
        initial_stop_loss=_to_decimal(row.get("initial_stop_loss")),
        final_stop_loss=_to_decimal(row.get("final_stop_loss")),
        take_profit=_to_decimal(row.get("take_profit")),
        entry_fee=entry_fee,
        exit_fee=exit_fee,
        fees=fees,
        gross_pnl=gross_pnl,
        net_pnl=net_pnl,
        pnl_percent=pnl_pct,
        roe_percent=roe_pct,
        risk_reward=_to_decimal(row.get("risk_reward")),
        exit_reason=str(row["exit_reason"]).strip() if row.get("exit_reason") is not None else None,
        pnl_source=raw_pnl_source,
        result=_infer_result(row.get("result"), net_pnl, gross_pnl),
        opened_at=opened_at,
        closed_at=closed_at,
        trade_duration_sec=duration,
        exchange_order_id=None,
        exchange_close_order_id=None,
        exchange_position_id=None,
        client_trade_uid=f"paper:{source_trade_id}" if source_trade_id else None,
        synced_to_supabase=synced_flag,
        synced_at=_ensure_utc(row.get("synced_at")),
        data_origin="sqlite_paper",
    )


def _completeness_score(entry: JournalEntryDTO) -> int:
    score = 0
    if entry.net_pnl is not None:
        score += 4
    if entry.fees is not None:
        score += 3
    if entry.entry_fee is not None and entry.exit_fee is not None:
        score += 2
    if entry.gross_pnl is not None:
        score += 2
    if entry.roe_percent is not None:
        score += 1
    if entry.risk_reward is not None:
        score += 1
    if entry.synced_to_supabase:
        score += 1
    return score


def _matches_filter(entry: JournalEntryDTO, flt: JournalFilter) -> bool:
    if flt.trading_modes and entry.trading_mode not in flt.trading_modes:
        return False
    if flt.trading_mode and entry.trading_mode != flt.trading_mode:
        return False
    if flt.slot_id and (entry.slot_id or "") != flt.slot_id:
        return False
    if flt.symbol and entry.symbol.upper() != flt.symbol.upper():
        return False
    if flt.strategy and (entry.strategy or "") != flt.strategy:
        return False
    if flt.side and entry.side.upper() != flt.side.upper():
        return False
    if flt.result and (entry.result or "").upper() != flt.result.upper():
        return False
    if flt.exit_reason and (entry.exit_reason or "") != flt.exit_reason:
        return False
    if flt.pnl_source and entry.pnl_source.upper() != flt.pnl_source.upper():
        return False
    if flt.exchange and entry.exchange.lower() != flt.exchange.lower():
        return False
    if flt.market_type and entry.market_type.lower() != flt.market_type.lower():
        return False
    if flt.date_from is not None:
        if entry.closed_at is None or entry.closed_at < flt.date_from:
            return False
    if flt.date_to is not None:
        if entry.closed_at is None or entry.closed_at > flt.date_to:
            return False
    if flt.min_net_pnl is not None:
        if entry.net_pnl is None or entry.net_pnl < flt.min_net_pnl:
            return False
    if flt.max_net_pnl is not None:
        if entry.net_pnl is None or entry.net_pnl > flt.max_net_pnl:
            return False
    if flt.synced_up_to is not None:
        # Watermark filtering: keep local unsynced entries or entries synced up to watermark
        if entry.synced_at is not None and entry.synced_at > flt.synced_up_to:
            return False
    if flt.cursor_closed_at is not None and flt.cursor_source_trade_id is not None:
        entry_dt = entry.closed_at or datetime.min.replace(tzinfo=timezone.utc)
        if flt.sort_direction == "desc":
            if (entry_dt, entry.source_trade_id) >= (
                flt.cursor_closed_at,
                flt.cursor_source_trade_id,
            ):
                return False
        else:
            if (entry_dt, entry.source_trade_id) <= (
                flt.cursor_closed_at,
                flt.cursor_source_trade_id,
            ):
                return False
    return True


def _sort_entries(
    entries: list[JournalEntryDTO],
    sort_by: str,
    sort_direction: str,
) -> list[JournalEntryDTO]:
    reverse = sort_direction.lower() == "desc"
    min_dt = datetime.min.replace(tzinfo=timezone.utc)

    def _primary_value(item: JournalEntryDTO) -> Any:
        val = getattr(item, sort_by, None)
        if isinstance(val, datetime):
            return _ensure_utc(val) or min_dt
        return val

    non_null_items = [e for e in entries if getattr(e, sort_by, None) is not None]
    null_items = [e for e in entries if getattr(e, sort_by, None) is None]

    non_null_items.sort(
        key=lambda e: (
            _primary_value(e),
            e.closed_at or min_dt,
            e.source_trade_id,
        ),
        reverse=reverse,
    )
    null_items.sort(
        key=lambda e: (e.closed_at or min_dt, e.source_trade_id),
        reverse=True,
    )
    return non_null_items + null_items


# ---------------------------------------------------------------------------
# JournalRepository (Hybrid Supabase + SQLite PAPER Fallback & Merge)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RepositoryFetchResult:
    entries: tuple[JournalEntryDTO, ...]
    source_ok: bool
    is_partial: bool
    data_sources: tuple[str, ...]
    unsynced_local_count: int
    synced_up_to: Optional[datetime]
    error_message: Optional[str] = None


class JournalRepository:
    """
    Hybrid read-only repository for Stark trade journals across PAPER, DEMO, and LIVE.
    - DEMO/LIVE: reads from Supabase `trade_journal`. If Supabase fails or is offline,
      marks `source_ok=False` and `is_partial=True` (never pretends DEMO/LIVE is complete).
    - PAPER: reads from Supabase `trade_journal` AND local SQLite `paper_trade_journal`
      (via `SqlitePaperRepository`), merging unsynced/local trades and deduplicating
      strictly by `(trading_mode, source_trade_id)`. If Supabase is offline, PAPER
      remains fully operational from local SQLite.
    """

    TABLE_NAME = "trade_journal"

    def __init__(
        self,
        supabase_client: Optional[Any] = None,
        paper_sqlite_repo: Optional[Any] = None,
        supabase_client_getter: Optional[Callable[[], Any]] = None,
        chunk_size: int = MAX_PAGE_SIZE,
        max_scan_rows: int = DEFAULT_MAX_SCAN_ROWS,
        sqlite_timeout_sec: float = 5.0,
        network_timeout_sec: Optional[float] = None,
    ) -> None:
        self._supabase_client = supabase_client
        self._paper_sqlite_repo = paper_sqlite_repo
        self._supabase_client_getter = supabase_client_getter
        self._chunk_size = max(1, min(MAX_PAGE_SIZE, int(chunk_size or MAX_PAGE_SIZE)))
        self._max_scan_rows = max(self._chunk_size, int(max_scan_rows or DEFAULT_MAX_SCAN_ROWS))
        self._sqlite_timeout_sec = max(0.05, float(sqlite_timeout_sec))
        self._network_timeout_sec = (
            max(0.05, float(network_timeout_sec)) if network_timeout_sec is not None else None
        )

    def _resolve_supabase_client(self) -> Optional[Any]:
        if self._supabase_client is not None:
            if hasattr(self._supabase_client, "is_connected"):
                is_conn = getattr(self._supabase_client, "is_connected")
                connected = bool(is_conn() if callable(is_conn) else is_conn)
                if not connected:
                    return None
                if hasattr(self._supabase_client, "client"):
                    return self._supabase_client.client
            return self._supabase_client
        if self._supabase_client_getter is not None:
            client = self._supabase_client_getter()
            if client is not None and hasattr(client, "is_connected"):
                is_conn = getattr(client, "is_connected")
                connected = bool(is_conn() if callable(is_conn) else is_conn)
                if not connected:
                    return None
                if hasattr(client, "client"):
                    return client.client
            return client
        return None

    def _fetch_supabase_rows(
        self,
        flt: JournalFilter,
        modes: tuple[str, ...],
    ) -> tuple[list[JournalEntryDTO], bool, Optional[str]]:
        client = self._resolve_supabase_client()
        if client is None:
            return [], False, "Supabase client unavailable or disconnected"

        collected: list[JournalEntryDTO] = []
        offset = 0
        batch_size = self._chunk_size
        start_mono = time.monotonic()

        try:
            postgrest_session = getattr(getattr(client, "postgrest", None), "session", None)
            if self._network_timeout_sec is not None and postgrest_session is not None:
                try:
                    postgrest_session.timeout = self._network_timeout_sec
                except Exception:
                    pass

            while offset < self._max_scan_rows:
                if (
                    self._network_timeout_sec is not None
                    and offset > 0
                    and (time.monotonic() - start_mono) >= self._network_timeout_sec
                ):
                    raise TimeoutError(
                        f"Supabase pagination scan exceeded network_timeout_sec ({self._network_timeout_sec:.2f}s)"
                    )

                query = client.table(self.TABLE_NAME).select("*")

                if len(modes) == 1:
                    query = query.eq("trading_mode", modes[0])
                elif len(modes) > 1 and hasattr(query, "in_"):
                    query = query.in_("trading_mode", list(modes))

                if flt.slot_id:
                    query = query.eq("slot_id", flt.slot_id)
                if flt.symbol:
                    query = query.eq("symbol", flt.symbol)
                if flt.strategy:
                    query = query.eq("strategy", flt.strategy)
                if flt.side:
                    query = query.eq("side", flt.side)
                if flt.result:
                    query = query.eq("result", flt.result)
                if flt.exit_reason:
                    query = query.eq("exit_reason", flt.exit_reason)
                if flt.pnl_source:
                    query = query.eq("pnl_source", flt.pnl_source)
                if flt.exchange:
                    query = query.eq("exchange", flt.exchange)
                if flt.market_type:
                    query = query.eq("market_type", flt.market_type)
                if flt.date_from is not None and hasattr(query, "gte"):
                    query = query.gte("closed_at", flt.date_from.isoformat())
                if flt.date_to is not None and hasattr(query, "lte"):
                    query = query.lte("closed_at", flt.date_to.isoformat())
                if flt.synced_up_to is not None and hasattr(query, "lte"):
                    query = query.lte("synced_at", flt.synced_up_to.isoformat())

                if hasattr(query, "order"):
                    desc = flt.sort_direction == "desc"
                    query = query.order(flt.sort_by, desc=desc)
                    if flt.sort_by != "closed_at":
                        query = query.order("closed_at", desc=True)
                    query = query.order("source_trade_id", desc=desc)

                if hasattr(query, "range"):
                    query = query.range(offset, offset + batch_size - 1)
                elif hasattr(query, "limit"):
                    query = query.limit(batch_size)

                response = query.execute()
                rows = getattr(response, "data", None) or []
                if not isinstance(rows, list) or not rows:
                    break

                for raw in rows:
                    if isinstance(raw, Mapping):
                        entry = map_supabase_row_to_entry(raw)
                        if entry.source_trade_id:
                            collected.append(entry)

                if len(rows) < batch_size or not hasattr(query, "range"):
                    break
                offset += len(rows)

            return collected, True, None
        except Exception as exc:
            logger.warning("Supabase trade_journal query failed: %s", exc)
            return [], False, f"Supabase query failed: {exc}"

    def _fetch_sqlite_paper_rows(
        self,
        flt: JournalFilter,
    ) -> tuple[list[JournalEntryDTO], bool, int, Optional[str]]:
        if self._paper_sqlite_repo is None:
            return [], False, 0, "Local SQLite PAPER repository not configured"

        if bool(getattr(self._paper_sqlite_repo, "is_quarantined", False)):
            q_reason = (
                getattr(self._paper_sqlite_repo, "quarantine_reason", None)
                or "Compte Paper en quarantaine."
            )
            return [], False, 0, f"SQLite PAPER repository in quarantine: {q_reason}"

        try:
            raw_rows: list[Mapping[str, Any]] = []
            repo = self._paper_sqlite_repo

            # 1. If a sqlite path or repository with _sqlite_path is provided, open a dedicated read-only WAL connection
            # so concurrent API reads never share a sqlite3.Connection across threads and never block PaperExecutionEngine.
            sqlite_conn: Optional[sqlite3.Connection] = None
            close_after = False
            busy_ms = int(self._sqlite_timeout_sec * 1000)
            if isinstance(repo, (str, Path)):
                sqlite_conn = sqlite3.connect(str(repo), timeout=self._sqlite_timeout_sec)
                sqlite_conn.row_factory = sqlite3.Row
                sqlite_conn.execute(f"PRAGMA busy_timeout = {busy_ms};")
                sqlite_conn.execute("PRAGMA query_only = ON;")
                close_after = True
            elif getattr(repo, "_sqlite_path", None) is not None and Path(str(getattr(repo, "_sqlite_path"))).exists():
                sqlite_conn = sqlite3.connect(
                    str(getattr(repo, "_sqlite_path")),
                    timeout=self._sqlite_timeout_sec,
                )
                sqlite_conn.row_factory = sqlite3.Row
                sqlite_conn.execute(f"PRAGMA busy_timeout = {busy_ms};")
                sqlite_conn.execute("PRAGMA query_only = ON;")
                close_after = True
            elif getattr(repo, "_conn", None) is not None:
                sqlite_conn = getattr(repo, "_conn")

            if sqlite_conn is not None:
                try:
                    clauses: list[str] = []
                    params: list[Any] = []
                    if flt.slot_id:
                        clauses.append("slot_id = ?")
                        params.append(flt.slot_id)
                    if flt.symbol:
                        clauses.append("UPPER(symbol) = ?")
                        params.append(flt.symbol.upper())
                    if flt.strategy:
                        clauses.append("strategy = ?")
                        params.append(flt.strategy)
                    if flt.result:
                        clauses.append("UPPER(result) = ?")
                        params.append(flt.result.upper())
                    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

                    offset = 0
                    batch_size = self._chunk_size
                    while offset < self._max_scan_rows:
                        batch_rows = sqlite_conn.execute(
                            f"SELECT * FROM paper_trade_journal {where_sql} ORDER BY id DESC LIMIT ? OFFSET ?",
                            [*params, batch_size, offset],
                        ).fetchall()
                        if not batch_rows:
                            break
                        raw_rows.extend(dict(r) for r in batch_rows)
                        if len(batch_rows) < batch_size:
                            break
                        offset += len(batch_rows)
                finally:
                    if close_after:
                        sqlite_conn.close()
            elif hasattr(repo, "_query_trade_journal_sync"):
                raw_rows = list(
                    repo._query_trade_journal_sync(
                        flt.slot_id,
                        flt.symbol,
                        self._max_scan_rows,
                    )
                )
            elif hasattr(repo, "query_trade_journal") and not inspect.iscoroutinefunction(
                repo.query_trade_journal
            ):
                raw_rows = list(
                    repo.query_trade_journal(
                        slot_id=flt.slot_id,
                        symbol=flt.symbol,
                        limit=self._max_scan_rows,
                    )
                )
            elif hasattr(repo, "list_trade_journal"):
                raw_rows = list(repo.list_trade_journal())
            else:
                return [], False, 0, "Unsupported SQLite PAPER repository interface"

            entries: list[JournalEntryDTO] = []
            unsynced_count = 0
            for raw in raw_rows:
                if isinstance(raw, Mapping):
                    entry = map_sqlite_paper_row_to_entry(raw)
                    if entry.source_trade_id:
                        entries.append(entry)
                        if not entry.synced_to_supabase:
                            unsynced_count += 1
            return entries, True, unsynced_count, None
        except Exception as exc:
            logger.warning("SQLite paper_trade_journal query failed: %s", exc)
            return [], False, 0, f"SQLite PAPER query failed: {exc}"

    def fetch_entries(self, journal_filter: Optional[JournalFilter] = None) -> RepositoryFetchResult:
        flt = (journal_filter or JournalFilter()).normalized()
        target_modes = flt.target_modes()
        needs_paper = "paper" in target_modes
        needs_exchange = any(m in ("demo", "live") for m in target_modes)

        supabase_entries, supabase_ok, supabase_err = self._fetch_supabase_rows(
            flt=flt,
            modes=target_modes,
        )

        sqlite_entries: list[JournalEntryDTO] = []
        sqlite_ok = False
        unsynced_local_count = 0
        sqlite_err: Optional[str] = None

        if needs_paper:
            sqlite_entries, sqlite_ok, unsynced_local_count, sqlite_err = (
                self._fetch_sqlite_paper_rows(flt)
            )

        # Deduplicate strictly by (trading_mode, source_trade_id)
        merged_map: dict[tuple[str, str], JournalEntryDTO] = {}
        for entry in supabase_entries:
            key = (entry.trading_mode, entry.source_trade_id)
            existing = merged_map.get(key)
            if existing is None or _completeness_score(entry) >= _completeness_score(existing):
                merged_map[key] = entry

        for local_entry in sqlite_entries:
            key = (local_entry.trading_mode, local_entry.source_trade_id)
            existing = merged_map.get(key)
            if existing is None:
                merged_map[key] = local_entry
            else:
                # Prefer the entry with the highest completeness score; if tied, keep Supabase synced status
                if _completeness_score(local_entry) > _completeness_score(existing):
                    merged_map[key] = replace(
                        local_entry,
                        synced_to_supabase=existing.synced_to_supabase or local_entry.synced_to_supabase,
                        synced_at=existing.synced_at or local_entry.synced_at,
                    )

        # Apply strict post-filtering and sorting in Python to guarantee consistent behavior across sources
        filtered = [e for e in merged_map.values() if _matches_filter(e, flt)]
        sorted_entries = _sort_entries(filtered, flt.sort_by, flt.sort_direction)

        # Determine data_sources, source_ok, is_partial, and error_message
        data_sources: list[str] = []
        if supabase_ok:
            data_sources.append("supabase")
        if needs_paper and sqlite_ok:
            data_sources.append("sqlite_paper")

        errors: list[str] = []
        paper_sqlite_configured_and_failed = (
            needs_paper and self._paper_sqlite_repo is not None and not sqlite_ok
        )
        if needs_exchange and not supabase_ok:
            if supabase_err:
                errors.append(supabase_err)
        if paper_sqlite_configured_and_failed and sqlite_err:
            errors.append(sqlite_err)
        if needs_paper and not supabase_ok and not sqlite_ok:
            if supabase_err and supabase_err not in errors:
                errors.append(supabase_err)
            if sqlite_err and sqlite_err not in errors:
                errors.append(sqlite_err)

        if needs_exchange and not needs_paper:
            source_ok = supabase_ok
            is_partial = not supabase_ok
        elif needs_paper and not needs_exchange:
            # PAPER is healthy if local SQLite succeeded (or if no local SQLite is configured and Supabase succeeded)
            if paper_sqlite_configured_and_failed:
                source_ok = False
                is_partial = True
            else:
                source_ok = supabase_ok or sqlite_ok
                is_partial = not source_ok
        else:
            # Combined PAPER + DEMO/LIVE query: if Supabase is down or configured PAPER SQLite failed -> partial!
            source_ok = supabase_ok and not paper_sqlite_configured_and_failed
            is_partial = not source_ok

        synced_timestamps = [e.synced_at for e in sorted_entries if e.synced_at is not None]
        watermark = max(synced_timestamps) if synced_timestamps else flt.synced_up_to

        return RepositoryFetchResult(
            entries=tuple(sorted_entries),
            source_ok=source_ok,
            is_partial=is_partial,
            data_sources=tuple(data_sources),
            unsynced_local_count=unsynced_local_count,
            synced_up_to=watermark,
            error_message="; ".join(errors) if errors else None,
        )


# ---------------------------------------------------------------------------
# JournalQueryService (Historical Consultation & Analytical Calculations)
# ---------------------------------------------------------------------------


class JournalQueryService:
    """
    Centralized historical and analytical query service for PAPER, DEMO, and LIVE journals.
    Strictly read-only and independent of ExecutionEngine, PaperExecutionEngine,
    SlotOrchestrator, Telegram, Rust, and OKX gateways.
    """

    def __init__(self, repository: JournalRepository) -> None:
        self._repository = repository

    @property
    def repository(self) -> JournalRepository:
        return self._repository

    def query_trades(self, journal_filter: Optional[JournalFilter] = None) -> JournalQueryDTO:
        flt = (journal_filter or JournalFilter()).normalized()
        fetch_result = self._repository.fetch_entries(flt)
        all_entries = fetch_result.entries
        total_count = len(all_entries)

        if flt.cursor_closed_at is not None and flt.cursor_source_trade_id is not None:
            # Cursor-based page starts from the beginning of the post-cursor slice
            page = 1
            start_idx = 0
            end_idx = flt.page_size
        else:
            page = flt.page
            start_idx = (page - 1) * flt.page_size
            end_idx = start_idx + flt.page_size

        page_items = all_entries[start_idx:end_idx]
        total_pages = max(1, (total_count + flt.page_size - 1) // flt.page_size) if total_count > 0 else 0
        has_next = end_idx < total_count
        has_previous = page > 1 or (
            flt.cursor_closed_at is not None and flt.cursor_source_trade_id is not None
        )

        next_cursor: Optional[str] = None
        if has_next and page_items:
            last_item = page_items[-1]
            next_cursor = _encode_cursor(last_item.closed_at, last_item.source_trade_id)

        pagination = JournalPaginationDTO(
            page=page,
            page_size=flt.page_size,
            total_count=total_count,
            total_pages=total_pages,
            has_next=has_next,
            has_previous=has_previous,
            next_cursor=next_cursor,
            synced_up_to=fetch_result.synced_up_to,
        )

        return JournalQueryDTO(
            items=tuple(page_items),
            pagination=pagination,
            applied_filter=flt,
            source_ok=fetch_result.source_ok,
            is_partial=fetch_result.is_partial,
            data_sources=fetch_result.data_sources,
            unsynced_local_count=fetch_result.unsynced_local_count,
            error_message=fetch_result.error_message,
        )

    @staticmethod
    def compute_statistics_from_entries(
        entries: tuple[JournalEntryDTO, ...] | list[JournalEntryDTO],
        *,
        source_ok: bool = True,
        is_partial: bool = False,
        error_message: Optional[str] = None,
    ) -> JournalStatisticsDTO:
        total_trades = len(entries)
        winning_trades = 0
        losing_trades = 0
        breakeven_trades = 0
        unclassified_trades = 0

        confirmed_count = 0
        paper_simulated_count = 0
        estimated_gross_count = 0
        incomplete_count = 0
        missing_net_pnl_count = 0
        missing_fees_count = 0

        gross_values: list[Decimal] = []
        net_values: list[Decimal] = []
        fee_values: list[Decimal] = []
        positive_nets: list[Decimal] = []
        negative_nets: list[Decimal] = []
        roe_values: list[Decimal] = []
        rr_values: list[Decimal] = []
        duration_values: list[Decimal] = []

        for entry in entries:
            # 1. Result classification
            if entry.result == "WIN":
                winning_trades += 1
            elif entry.result == "LOSS":
                losing_trades += 1
            elif entry.result == "BREAKEVEN":
                breakeven_trades += 1
            else:
                unclassified_trades += 1

            # 2. PnL source tracking (4 mandatory categories)
            src = (entry.pnl_source or "INCOMPLETE").upper()
            if src == "EXCHANGE_CONFIRMED":
                confirmed_count += 1
            elif src == "PAPER_SIMULATED":
                paper_simulated_count += 1
            elif src == "ESTIMATED_GROSS":
                estimated_gross_count += 1
            else:
                incomplete_count += 1

            # 3. Financial values (NULL is NEVER converted to 0)
            if entry.gross_pnl is not None:
                gross_values.append(entry.gross_pnl)

            if entry.net_pnl is not None:
                net_values.append(entry.net_pnl)
                if entry.net_pnl > Decimal("0"):
                    positive_nets.append(entry.net_pnl)
                elif entry.net_pnl < Decimal("0"):
                    negative_nets.append(entry.net_pnl)
            else:
                missing_net_pnl_count += 1

            if entry.fees is not None:
                fee_values.append(entry.fees)
            else:
                missing_fees_count += 1

            if entry.roe_percent is not None:
                roe_values.append(entry.roe_percent)

            if entry.risk_reward is not None:
                rr_values.append(entry.risk_reward)

            if entry.trade_duration_sec is not None:
                duration_values.append(Decimal(entry.trade_duration_sec))

        classified_count = winning_trades + losing_trades + breakeven_trades
        win_rate_pct: Optional[Decimal] = None
        if classified_count > 0:
            win_rate_pct = (Decimal(winning_trades) / Decimal(classified_count)) * Decimal("100")

        if total_trades == 0:
            gross_pnl_total: Optional[Decimal] = Decimal("0") if source_ok else None
            net_pnl_total: Optional[Decimal] = Decimal("0") if source_ok else None
            total_fees: Optional[Decimal] = Decimal("0") if source_ok else None
        else:
            gross_pnl_total = sum(gross_values, Decimal("0")) if gross_values else None
            net_pnl_total = sum(net_values, Decimal("0")) if net_values else None
            total_fees = sum(fee_values, Decimal("0")) if fee_values else None

        average_win: Optional[Decimal] = None
        if positive_nets:
            average_win = sum(positive_nets, Decimal("0")) / Decimal(len(positive_nets))

        average_loss: Optional[Decimal] = None
        if negative_nets:
            average_loss = sum(negative_nets, Decimal("0")) / Decimal(len(negative_nets))

        profit_factor: Optional[Decimal] = None
        if positive_nets and negative_nets:
            sum_wins = sum(positive_nets, Decimal("0"))
            sum_losses_abs = abs(sum(negative_nets, Decimal("0")))
            if sum_losses_abs > Decimal("0"):
                profit_factor = sum_wins / sum_losses_abs

        expectancy_net: Optional[Decimal] = None
        if net_values:
            expectancy_net = sum(net_values, Decimal("0")) / Decimal(len(net_values))

        best_trade_pnl: Optional[Decimal] = max(net_values) if net_values else None
        worst_trade_pnl: Optional[Decimal] = min(net_values) if net_values else None

        average_roe_pct: Optional[Decimal] = (
            sum(roe_values, Decimal("0")) / Decimal(len(roe_values)) if roe_values else None
        )
        average_risk_reward: Optional[Decimal] = (
            sum(rr_values, Decimal("0")) / Decimal(len(rr_values)) if rr_values else None
        )
        average_duration_sec: Optional[Decimal] = (
            sum(duration_values, Decimal("0")) / Decimal(len(duration_values))
            if duration_values
            else None
        )

        # Chronological streaks & maximum drawdown
        min_dt = datetime.min.replace(tzinfo=timezone.utc)
        chronological = sorted(
            entries,
            key=lambda e: (e.closed_at or min_dt, e.source_trade_id),
        )

        max_win_streak = 0
        max_loss_streak = 0
        cur_win = 0
        cur_loss = 0
        current_streak = 0

        for entry in chronological:
            if entry.result == "WIN":
                cur_win += 1
                cur_loss = 0
                if cur_win > max_win_streak:
                    max_win_streak = cur_win
                current_streak = cur_win
            elif entry.result == "LOSS":
                cur_loss += 1
                cur_win = 0
                if cur_loss > max_loss_streak:
                    max_loss_streak = cur_loss
                current_streak = -cur_loss
            elif entry.result == "BREAKEVEN":
                cur_win = 0
                cur_loss = 0
                current_streak = 0

        max_drawdown_pnl: Optional[Decimal] = None
        net_chronological = [
            e for e in chronological if e.net_pnl is not None and e.closed_at is not None
        ]
        if net_chronological:
            cumulative = Decimal("0")
            peak = Decimal("0")
            max_dd = Decimal("0")
            for entry in net_chronological:
                assert entry.net_pnl is not None
                cumulative += entry.net_pnl
                if cumulative > peak:
                    peak = cumulative
                dd = peak - cumulative
                if dd > max_dd:
                    max_dd = dd
            max_drawdown_pnl = max_dd

        is_complete = (
            source_ok
            and not is_partial
            and incomplete_count == 0
            and missing_net_pnl_count == 0
            and missing_fees_count == 0
        )

        return JournalStatisticsDTO(
            total_trades=total_trades,
            winning_trades=winning_trades,
            losing_trades=losing_trades,
            breakeven_trades=breakeven_trades,
            unclassified_trades=unclassified_trades,
            win_rate_pct=win_rate_pct,
            gross_pnl_total=gross_pnl_total,
            net_pnl_total=net_pnl_total,
            total_fees=total_fees,
            average_win=average_win,
            average_loss=average_loss,
            profit_factor=profit_factor,
            expectancy_net=expectancy_net,
            best_trade_pnl=best_trade_pnl,
            worst_trade_pnl=worst_trade_pnl,
            max_drawdown_pnl=max_drawdown_pnl,
            average_roe_pct=average_roe_pct,
            average_risk_reward=average_risk_reward,
            average_duration_sec=average_duration_sec,
            max_win_streak=max_win_streak,
            max_loss_streak=max_loss_streak,
            current_streak=current_streak,
            confirmed_count=confirmed_count,
            paper_simulated_count=paper_simulated_count,
            estimated_gross_count=estimated_gross_count,
            incomplete_count=incomplete_count,
            missing_net_pnl_count=missing_net_pnl_count,
            missing_fees_count=missing_fees_count,
            is_complete=is_complete,
            source_ok=source_ok,
            is_partial=is_partial,
            error_message=error_message,
        )

    def get_statistics(self, journal_filter: Optional[JournalFilter] = None) -> JournalStatisticsDTO:
        flt = (journal_filter or JournalFilter()).normalized()
        fetch_result = self._repository.fetch_entries(flt)
        return self.compute_statistics_from_entries(
            fetch_result.entries,
            source_ok=fetch_result.source_ok,
            is_partial=fetch_result.is_partial,
            error_message=fetch_result.error_message,
        )

    def get_performance_by_category(
        self,
        group_by: str,
        journal_filter: Optional[JournalFilter] = None,
    ) -> tuple[JournalPerformanceDTO, ...]:
        cleaned_group = (group_by or "").strip().lower()
        if cleaned_group not in VALID_GROUP_BY:
            raise ValueError(
                f"Unsupported group_by '{group_by}'. Expected one of {VALID_GROUP_BY}."
            )

        flt = (journal_filter or JournalFilter()).normalized()
        fetch_result = self._repository.fetch_entries(flt)

        buckets: dict[str, list[JournalEntryDTO]] = {}
        for entry in fetch_result.entries:
            key = self._extract_group_key(entry, cleaned_group)
            buckets.setdefault(key, []).append(entry)

        results: list[JournalPerformanceDTO] = []
        for key in sorted(buckets.keys()):
            stats = self.compute_statistics_from_entries(
                buckets[key],
                source_ok=fetch_result.source_ok,
                is_partial=fetch_result.is_partial,
                error_message=fetch_result.error_message,
            )
            results.append(
                JournalPerformanceDTO(
                    group_by=cleaned_group,
                    group_key=key,
                    statistics=stats,
                )
            )
        return tuple(results)

    @staticmethod
    def _extract_group_key(entry: JournalEntryDTO, group_by: str) -> str:
        if group_by == "strategy":
            return entry.strategy or "UNKNOWN"
        if group_by == "symbol":
            return entry.symbol or "UNKNOWN"
        if group_by in ("trading_mode", "environment"):
            return entry.trading_mode
        if group_by in ("slot_id", "slot"):
            return entry.slot_id or "UNASSIGNED"
        if group_by == "exit_reason":
            return entry.exit_reason or "UNKNOWN"
        if group_by in ("day", "period"):
            if entry.closed_at is None:
                return "UNKNOWN"
            return entry.closed_at.strftime("%Y-%m-%d")
        if group_by == "week":
            if entry.closed_at is None:
                return "UNKNOWN"
            iso_year, iso_week, _ = entry.closed_at.isocalendar()
            return f"{iso_year}-W{iso_week:02d}"
        if group_by == "month":
            if entry.closed_at is None:
                return "UNKNOWN"
            return entry.closed_at.strftime("%Y-%m")
        return "UNKNOWN"

    def get_equity_and_drawdown_curve(
        self,
        journal_filter: Optional[JournalFilter] = None,
    ) -> tuple[CumulativePnlPointDTO, ...]:
        flt = (journal_filter or JournalFilter()).normalized()
        fetch_result = self._repository.fetch_entries(flt)

        eligible = [
            e
            for e in fetch_result.entries
            if e.net_pnl is not None and e.closed_at is not None
        ]
        eligible.sort(key=lambda e: (e.closed_at, e.source_trade_id))  # type: ignore[arg-type]

        points: list[CumulativePnlPointDTO] = []
        cumulative = Decimal("0")
        peak = Decimal("0")

        for idx, entry in enumerate(eligible, start=1):
            assert entry.net_pnl is not None
            assert entry.closed_at is not None
            cumulative += entry.net_pnl
            if cumulative > peak:
                peak = cumulative
            drawdown = peak - cumulative
            points.append(
                CumulativePnlPointDTO(
                    index=idx,
                    trading_mode=entry.trading_mode,
                    source_trade_id=entry.source_trade_id,
                    symbol=entry.symbol,
                    closed_at=entry.closed_at,
                    trade_net_pnl=entry.net_pnl,
                    cumulative_net_pnl=cumulative,
                    peak_cumulative_net_pnl=peak,
                    drawdown_pnl=drawdown,
                    pnl_source=entry.pnl_source,
                )
            )
        return tuple(points)

    def compare_environments(
        self,
        journal_filter: Optional[JournalFilter] = None,
    ) -> dict[str, JournalStatisticsDTO]:
        base_filter = (journal_filter or JournalFilter()).normalized()
        comparison: dict[str, JournalStatisticsDTO] = {}
        for mode in VALID_TRADING_MODES:
            mode_filter = replace(
                base_filter,
                trading_mode=mode,
                trading_modes=(mode,),
            )
            comparison[mode] = self.get_statistics(mode_filter)
        return comparison
