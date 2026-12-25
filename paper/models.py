"""Modèles métier persistables du paper trading.

Ils ne connaissent ni gateway, ni API key, ni exchange privé.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
from uuid import uuid4

from strategy.models import TradeSide


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def decimal(value: Decimal | int | float | str) -> Decimal:
    """Conversion sûre : ne jamais construire Decimal directement depuis float."""
    return value if isinstance(value, Decimal) else Decimal(str(value))


class VirtualOrderStatus(str, Enum):
    PENDING = "PENDING"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    EXPIRED = "EXPIRED"


class VirtualPositionStatus(str, Enum):
    OPEN = "OPEN"
    CLOSED = "CLOSED"


class ExitReason(str, Enum):
    TAKE_PROFIT = "TAKE_PROFIT"
    STOP_LOSS = "STOP_LOSS"
    MANUAL = "MANUAL"
    SYSTEM = "SYSTEM"


@dataclass(slots=True)
class VirtualOrder:
    idempotency_key: str
    slot_id: str
    symbol: str
    side: TradeSide
    requested_price: Decimal
    quantity: Decimal
    leverage: int
    reserved_margin: Decimal
    source_candle_time: int
    stop_loss: Decimal
    take_profit: Decimal
    strategy: str
    exchange: str = "PAPER"
    market_type: str = "FUTURES"
    risk_reward: Decimal | None = None
    id: str = field(default_factory=lambda: str(uuid4()))
    signal_id: str | None = None
    order_type: str = "LIMIT"
    filled_price: Decimal | None = None
    status: VirtualOrderStatus = VirtualOrderStatus.PENDING
    created_at: datetime = field(default_factory=utcnow)
    filled_at: datetime | None = None
    cancelled_at: datetime | None = None
    expires_at: datetime | None = None
    last_processed_candle_time: int | None = None
    tp_sl_policy_json: str | None = None


@dataclass(slots=True)
class VirtualPosition:
    trade_id: str
    order_id: str
    slot_id: str
    symbol: str
    side: TradeSide
    entry_price: Decimal
    quantity: Decimal
    leverage: int
    margin: Decimal
    initial_stop_loss: Decimal
    stop_loss: Decimal
    take_profit: Decimal
    entry_fee: Decimal
    opening_candle_time: int
    initial_take_profit: Decimal | None = None
    is_be_reached: bool = False
    last_swing_sl: Decimal | None = None
    tp_sl_policy_json: str | None = None
    strategy: str = ""
    exchange: str = "PAPER"
    market_type: str = "FUTURES"
    risk_reward: Decimal | None = None
    id: str = field(default_factory=lambda: str(uuid4()))
    closed_at: datetime | None = None
    exit_price: Decimal | None = None
    exit_reason: ExitReason | None = None
    gross_pnl: Decimal | None = None
    realized_pnl: Decimal | None = None
    exit_fee: Decimal = Decimal("0")
    fees: Decimal = Decimal("0")
    status: VirtualPositionStatus = VirtualPositionStatus.OPEN
    last_processed_candle_time: int | None = None
    opened_at: datetime = field(default_factory=utcnow)


@dataclass(slots=True)
class VirtualBalance:
    initial_balance: Decimal
    account_id: str = "paper-main"
    available_balance: Decimal | None = None
    reserved_margin: Decimal = Decimal("0")
    realized_pnl: Decimal = Decimal("0")  # brut ; les frais restent séparés
    unrealized_pnl: Decimal = Decimal("0")
    fees: Decimal = Decimal("0")
    equity: Decimal | None = None
    version: int = 0
    updated_at: datetime = field(default_factory=utcnow)

    def __post_init__(self) -> None:
        self.initial_balance = decimal(self.initial_balance)
        self.reserved_margin = decimal(self.reserved_margin)
        self.realized_pnl = decimal(self.realized_pnl)
        self.unrealized_pnl = decimal(self.unrealized_pnl)
        self.fees = decimal(self.fees)
        self.recalculate()

    def recalculate(self) -> None:
        self.equity = self.initial_balance + self.realized_pnl + self.unrealized_pnl - self.fees
        self.available_balance = self.equity - self.reserved_margin
        self.version += 1
        self.updated_at = utcnow()
