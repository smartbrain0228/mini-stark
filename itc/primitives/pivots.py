from __future__ import annotations

from market.candles import Candle
from itc.models import Pivot


def find_pivots(
    candles: list[Candle],
    window: int = 2,
) -> tuple[list[Pivot], list[Pivot]]:
    """
    Détecte les Swing Highs et Swing Lows.

    Une bougie est un Swing High si son High est supérieur
    aux 'window' bougies avant et après.

    Une bougie est un Swing Low si son Low est inférieur
    aux 'window' bougies avant et après.
    """
    highs: list[Pivot] = []
    lows: list[Pivot] = []

    if len(candles) < (window * 2) + 1:
        return highs, lows

    for i in range(window, len(candles) - window):
        candle = candles[i]
        is_high = True
        is_low = True

        for j in range(i - window, i + window + 1):
            if j == i:
                continue

            if candles[j].high >= candle.high:
                is_high = False

            if candles[j].low <= candle.low:
                is_low = False

        if is_high:
            highs.append(
                Pivot(
                    index=i,
                    time=candle.time,
                    price=candle.high,
                )
            )

        if is_low:
            lows.append(
                Pivot(
                    index=i,
                    time=candle.time,
                    price=candle.low,
                )
            )

    return highs, lows
