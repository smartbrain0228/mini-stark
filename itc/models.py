from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class Bias(str, Enum):
    BULLISH = "bullish"
    BEARISH = "bearish"
    NEUTRAL = "neutral"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Enum):
            return self.value == other.value
        return str(self.value) == str(other)


class Zone(str, Enum):
    DISCOUNT = "discount"
    PREMIUM = "premium"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Enum):
            return self.value == other.value
        return str(self.value) == str(other)


@dataclass(slots=True, frozen=True)
class Pivot:
    index: int
    time: int
    price: float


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
class PremiumDiscountResult:
    spot_high: float
    spot_low: float
    spot_midpoint: float
    futures_high: float
    futures_low: float
    futures_midpoint: float
    spot_zone: Zone
    futures_zone: Zone
    is_discount: bool
    is_premium: bool
    is_valid: bool
    reason: str


@dataclass(slots=True, frozen=True)
class DisplacementEvent:
    direction: Bias
    candle_index: int
    candle_time: int
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    body: float
    range: float
    body_ratio: float
    wick_ratio: float
    relative_strength: float


class OrderBlockStatus(str, Enum):
    CANDIDATE = "candidate"
    CONFIRMED = "confirmed"
    INVALIDATED = "invalidated"
    MITIGATED = "mitigated"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Enum):
            return self.value == other.value
        return str(self.value) == str(other)


@dataclass(slots=True, frozen=True)
class OrderBlock:
    direction: Bias
    status: OrderBlockStatus
    source_index: int
    source_time: int
    confirmation_index: int | None
    confirmation_time: int | None
    high: float
    low: float
    open_price: float
    close_price: float
    displacement: DisplacementEvent | None = None
    bos: BosEvent | None = None
    is_mitigated: bool = False
    invalidation_index: int | None = None
    invalidation_time: int | None = None
    mitigation_index: int | None = None
    mitigation_time: int | None = None


class BreakerBlockStatus(str, Enum):
    ACTIVE = "active"
    INVALIDATED = "invalidated"
    MITIGATED = "mitigated"

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Enum):
            return self.value == other.value
        return str(self.value) == str(other)


@dataclass(slots=True, frozen=True)
class BreakerBlock:
    direction: Bias
    status: BreakerBlockStatus
    source_ob: OrderBlock
    confirmation_index: int
    confirmation_time: int
    high: float
    low: float
    opposite_bos: BosEvent
    is_mitigated: bool = False
    invalidation_index: int | None = None
    invalidation_time: int | None = None
    mitigation_index: int | None = None
    mitigation_time: int | None = None


@dataclass(slots=True, frozen=True)
class DirectionalAlignmentResult:
    is_aligned: bool
    aligned_bias: Bias
    spot_bias: Bias
    futures_bias: Bias
    reason: str
    spot_highs: tuple[Pivot, ...] = ()
    spot_lows: tuple[Pivot, ...] = ()
    futures_highs: tuple[Pivot, ...] = ()
    futures_lows: tuple[Pivot, ...] = ()
