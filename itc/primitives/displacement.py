from __future__ import annotations

import statistics
from market.candles import Candle
from itc.models import Bias, DisplacementEvent


def find_displacement(
    candles: list[Candle],
    candle_index: int | None = None,
    min_body_ratio: float = 0.6,
    max_wick_ratio: float = 0.25,
    lookback: int = 20,
    min_relative_strength: float = 1.5,
    min_lookback: int = 3,
) -> DisplacementEvent | None:
    """
    Identifie si une bougie donnée (par défaut la dernière clôturée)
    constitue un déplacement directionnel impulsif (Displacement).

    Règles V1 :
    1. Direction : Bullish (close > open) ou Bearish (close < open). Doji (close == open) rejeté.
    2. Structure :
       - range = high - low (si range == 0 -> rejet)
       - body = abs(close - open)
       - body_ratio = body / range >= min_body_ratio
    3. Position de clôture :
       - Bullish : upper_wick_ratio = (high - close) / range <= max_wick_ratio
       - Bearish : lower_wick_ratio = (close - low) / range <= max_wick_ratio
    4. Force relative sans lookahead :
       - Fenêtre de référence strictement antérieure : candles[max(0, i - lookback): i]
       - relative_strength = current_body / median(previous_bodies) >= min_relative_strength
       - Garde explicite si median(previous_bodies) == 0.
    """
    if not candles:
        return None

    if candle_index is None:
        candle_index = len(candles) - 1

    if candle_index < min_lookback or candle_index >= len(candles):
        return None

    c = candles[candle_index]

    # 1. Direction (Doji rejeté)
    if c.close == c.open:
        return None

    direction = Bias.BULLISH if c.close > c.open else Bias.BEARISH

    # 2. Structure
    c_range = c.high - c.low
    if c_range <= 0.0:
        return None

    body = abs(c.close - c.open)
    body_ratio = body / c_range
    if body_ratio < min_body_ratio:
        return None

    # 3. Position de la clôture (mèche frontale)
    if direction == Bias.BULLISH:
        front_wick = c.high - c.close
    else:
        front_wick = c.close - c.low

    wick_ratio = front_wick / c_range
    if wick_ratio > max_wick_ratio:
        return None

    # 4. Force relative sans lookahead (médiane locale)
    start_lookback = max(0, candle_index - lookback)
    prev_candles = candles[start_lookback:candle_index]

    if len(prev_candles) < min_lookback:
        return None

    prev_bodies = [abs(p.close - p.open) for p in prev_candles]
    med_body = statistics.median(prev_bodies)

    if med_body <= 0.0:
        return None

    relative_strength = body / med_body
    if relative_strength < min_relative_strength:
        return None

    return DisplacementEvent(
        direction=direction,
        candle_index=candle_index,
        candle_time=c.time,
        open_price=c.open,
        high_price=c.high,
        low_price=c.low,
        close_price=c.close,
        body=body,
        range=c_range,
        body_ratio=body_ratio,
        wick_ratio=wick_ratio,
        relative_strength=relative_strength,
    )


def find_all_displacements(
    candles: list[Candle],
    min_body_ratio: float = 0.6,
    max_wick_ratio: float = 0.25,
    lookback: int = 20,
    min_relative_strength: float = 1.5,
    min_lookback: int = 3,
) -> list[DisplacementEvent]:
    """
    Scanne l'historique de bougies et retourne tous les événements de Displacement
    détectés, chacun calculé strictement avec son contexte passé.
    """
    displacements: list[DisplacementEvent] = []
    if len(candles) <= min_lookback:
        return displacements

    for i in range(min_lookback, len(candles)):
        disp = find_displacement(
            candles=candles,
            candle_index=i,
            min_body_ratio=min_body_ratio,
            max_wick_ratio=max_wick_ratio,
            lookback=lookback,
            min_relative_strength=min_relative_strength,
            min_lookback=min_lookback,
        )
        if disp is not None:
            displacements.append(disp)

    return displacements
