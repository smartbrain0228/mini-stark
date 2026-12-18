from __future__ import annotations

from config.risk_management import (
    HIGH_VOLATILITY_MULTIPLIER,
    HIGH_VOLATILITY_THRESHOLD,
    LOW_VOLATILITY_MULTIPLIER,
    LOW_VOLATILITY_THRESHOLD,
    NORMAL_VOLATILITY_MULTIPLIER,
    VOLATILITY_PERIOD,
)
from market.candles import Candle


def calculate_volatility(
    candles: list[Candle],
    period: int = VOLATILITY_PERIOD,
) -> float:
    """
    Calcule la volatilité relative du marché.

    Retourne :

    - < LOW_VOLATILITY_THRESHOLD :
      marché calme.

    - Entre LOW_VOLATILITY_THRESHOLD
      et HIGH_VOLATILITY_THRESHOLD :
      marché normal.

    - > HIGH_VOLATILITY_THRESHOLD :
      marché très volatile.
    """

    if len(candles) < period:
        return NORMAL_VOLATILITY_MULTIPLIER

    ranges: list[float] = [
        candle.high - candle.low
        for candle in candles[-period:]
    ]

    average_range = sum(ranges) / period

    if average_range == 0:
        return NORMAL_VOLATILITY_MULTIPLIER

    current_range = (
        candles[-1].high
        - candles[-1].low
    )

    return current_range / average_range


def volatility_multiplier(
    volatility: float,
) -> float:
    """
    Retourne le multiplicateur utilisé par
    le Stop Loss dynamique.

    Marché calme :
        Le Stop Loss devient plus serré.

    Marché normal :
        Le Stop Loss reste inchangé.

    Marché très volatile :
        Le Stop Loss devient plus large
        afin de laisser respirer le marché.
    """

    if volatility < LOW_VOLATILITY_THRESHOLD:
        return LOW_VOLATILITY_MULTIPLIER

    if volatility > HIGH_VOLATILITY_THRESHOLD:
        return HIGH_VOLATILITY_MULTIPLIER

    return NORMAL_VOLATILITY_MULTIPLIER


__all__ = (
    "calculate_volatility",
    "volatility_multiplier",
)