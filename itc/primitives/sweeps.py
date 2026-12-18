from __future__ import annotations

from market.candles import Candle
from itc.models import Bias, Pivot, SweepEvent


def find_sweep(
    candles: list[Candle],
    bias: Bias,
    highs: list[Pivot],
    lows: list[Pivot],
) -> SweepEvent | None:
    """
    Recherche un Liquidity Sweep.

    Bullish :
        - La mèche casse un Swing Low.
        - La bougie clôture au-dessus du Swing Low.

    Bearish :
        - La mèche casse un Swing High.
        - La bougie clôture sous le Swing High.
    """
    if bias == Bias.BULLISH or bias == "bullish":
        for pivot in reversed(lows):
            for index in range(pivot.index + 1, len(candles)):
                candle = candles[index]
                if (
                    candle.low < pivot.price
                    and candle.close > pivot.price
                ):
                    return SweepEvent(
                        direction=Bias.BULLISH,
                        swept_pivot_index=pivot.index,
                        swept_price=pivot.price,
                        candle_index=index,
                        candle_time=candle.time,
                        extreme_price=candle.low,
                        close_price=candle.close,
                    )

    elif bias == Bias.BEARISH or bias == "bearish":
        for pivot in reversed(highs):
            for index in range(pivot.index + 1, len(candles)):
                candle = candles[index]
                if (
                    candle.high > pivot.price
                    and candle.close < pivot.price
                ):
                    return SweepEvent(
                        direction=Bias.BEARISH,
                        swept_pivot_index=pivot.index,
                        swept_price=pivot.price,
                        candle_index=index,
                        candle_time=candle.time,
                        extreme_price=candle.high,
                        close_price=candle.close,
                    )

    return None
