from __future__ import annotations

from market.candles import Candle
from itc.models import Bias, BosEvent, Pivot


def find_bos(
    candles: list[Candle],
    bias: Bias,
    highs: list[Pivot],
    lows: list[Pivot],
) -> BosEvent | None:
    """
    Break Of Structure (BOS)

    Bullish :
        Clôture au-dessus du dernier Swing High confirmé.

    Bearish :
        Clôture sous le dernier Swing Low confirmé.
    """
    if bias == Bias.BULLISH or bias == "bullish":
        if not highs:
            return None

        reference = highs[-1]

        for index in range(reference.index + 1, len(candles)):
            candle = candles[index]
            if candle.close > reference.price:
                return BosEvent(
                    direction=Bias.BULLISH,
                    pivot_index=reference.index,
                    pivot_price=reference.price,
                    candle_index=index,
                    candle_time=candle.time,
                    close_price=candle.close,
                )

    else:
        if not lows:
            return None

        reference = lows[-1]

        for index in range(reference.index + 1, len(candles)):
            candle = candles[index]
            if candle.close < reference.price:
                return BosEvent(
                    direction=Bias.BEARISH,
                    pivot_index=reference.index,
                    pivot_price=reference.price,
                    candle_index=index,
                    candle_time=candle.time,
                    close_price=candle.close,
                )

    return None
