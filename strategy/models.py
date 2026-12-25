from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum

from typing import TYPE_CHECKING

from config.capital_profiles import CapitalProfile
from config.leverage_profiles import LeverageProfile
from config.risk_profiles import RiskProfile
from config.strategies import Strategy
from config.timeframe_profiles import TimeframeProfile

if TYPE_CHECKING:
    from core.models.slot import Slot

class Zone(str, Enum):
    DISCOUNT = "discount"
    PREMIUM = "premium"


class Bias(Enum):
    BULLISH = "bullish"
    BEARISH = "bearish"
    NEUTRAL = "neutral"


class TradeSide(Enum):
    BUY = "BUY"
    SELL = "SELL"

class PositionSide(Enum):
    LONG = "LONG"
    SHORT = "SHORT"

class SignalStatus(Enum):
    NO_BIAS = "NO_BIAS"
    WAITING_PREMIUM_DISCOUNT = "WAITING_PREMIUM_DISCOUNT"
    WAITING_SWEEP = "WAITING_SWEEP"
    WAITING_MSS = "WAITING_MSS"
    WAITING_FVG = "WAITING_FVG"
    READY = "READY"


class TradeStatus(Enum):
    PENDING = "PENDING"
    OPEN = "OPEN"
    CLOSED = "CLOSED"
    CANCELED = "CANCELED"


@dataclass(slots=True, frozen=True)
class PremiumDiscountZone:
    high: float
    low: float
    midpoint: float
    current_price: float
    is_premium: bool
    is_discount: bool


@dataclass(slots=True, frozen=True)
class SweepEvent:
    direction: Bias
    swept_pivot_index: int
    swept_price: float
    candle_index: int
    candle_time: int
    extreme_price: float
    close_price: float


@dataclass(slots=True, frozen=True)
class MssEvent:
    direction: Bias
    pivot_index: int
    pivot_price: float
    candle_index: int
    candle_time: int
    close_price: float

@dataclass(slots=True, frozen=True)
class BosEvent:
    direction: Bias
    pivot_index: int
    pivot_price: float
    candle_index: int
    candle_time: int
    close_price: float

@dataclass(slots=True, frozen=True)
class FvgEvent:
    direction: Bias
    start_index: int
    middle_index: int
    end_index: int
    lower_price: float
    upper_price: float
    midpoint: float
    candle_time: int


@dataclass(slots=True, frozen=True)
class TradePlan:
    side: TradeSide
    entry_price: float
    stop_loss: float
    take_profit: float
    risk_per_unit: float
    reward_per_unit: float
    reward_risk_ratio: float

    desired_capital: float | None = None
    desired_risk_pct: float | None = None
    desired_risk_usdt: float | None = None
    requested_leverage: int | None = None


@dataclass(slots=True, frozen=True)
class Signal:
    strategy: str
    status: SignalStatus

    spot_bias: Bias
    futures_bias: Bias
    reason: str

    premium_discount: PremiumDiscountZone | None = None

    sweep: SweepEvent | None = None
    mss: MssEvent | None = None
    fvg: FvgEvent | None = None
    bos: BosEvent | None = None

    trade_plan: TradePlan | None = None

    id: str | None = None
    created_at: str | None = None


@dataclass(slots=True)
class Trade:
    """
    Représente un trade exécuté.

    Cette classe est la source de vérité pour :
    - l'exécution
    - le stockage
    - les statistiques
    - les rapports
    """

    # ==========================================================
    # Market Information
    # ==========================================================

    symbol: str

    strategy: Strategy

    timeframe_profile: TimeframeProfile

    side: TradeSide

    status: TradeStatus

    # ==========================================================
    # Entry Information
    # ==========================================================

    entry_price: Decimal

    # Quantite reellement utilise
    # pour la position
    quantity: Decimal

    # Stop Loss choisi par la stratégie 
    initial_stop_loss: Decimal

    # Stop Loss actuellement utilisé
    # (modifié par le Stop Loss dynamique)
    stop_loss: Decimal

    take_profit: Decimal

    # ==========================================================
    # Trade Configuration
    # ==========================================================

    capital_profile: CapitalProfile

    risk_profile: RiskProfile

    leverage_profile: LeverageProfile

    # ==========================================================
    # Identification
    # ==========================================================

    slot: Slot

    id: str | None = None

    client_trade_uid: str | None = None

    # ==========================================================
    # Exit Information
    # ==========================================================

    exit_price: Decimal | None = None

    # ==========================================================
    # Financial Results
    # ==========================================================

    pnl: Decimal | None = None

    gross_pnl: Decimal | None = None

    net_pnl: Decimal | None = None

    pnl_percent: Decimal | None = None

    roe_percent: Decimal | None = None

    reward_risk_ratio: Decimal | None = None

    entry_fee: Decimal | None = None

    exit_fee: Decimal | None = None

    fees: Decimal | None = None

    slippage: Decimal = Decimal("0")

    exit_reason: str | None = None

    pnl_source: str | None = None

    exchange_order_id: str | None = None

    exchange_close_order_id: str | None = None

    exchange_position_id: str | None = None

    # ==========================================================
    # Trade Management
    # ==========================================================

    is_be_reached: bool = False

    last_swing_sl: Decimal | None = None

    initial_take_profit: Decimal | None = None

    tp_sl_policy_json: str | None = None

    # ==========================================================
    # Performance Metrics
    # ==========================================================

    analysis_time: timedelta | None = None

    execution_time: timedelta | None = None

    # ==========================================================
    # Timestamps
    # ==========================================================

    created_at: datetime | None = None

    closed_at: datetime | None = None