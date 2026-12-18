from __future__ import annotations

from market.candles import Candle
from itc.models import Bias, FvgEvent, MssEvent


def find_fvg(
    candles: list[Candle],
    mss: MssEvent,
) -> FvgEvent | None:
    """
    Recherche un Fair Value Gap (FVG)
    après un Market Structure Shift.

    Bullish :
        Candle1.high < Candle3.low

    Bearish :
        Candle1.low > Candle3.high
    """
    start = max(mss.candle_index - 1, 1)

    for index in range(start, len(candles) - 1):
        left = candles[index - 1]
        middle = candles[index]
        right = candles[index + 1]

        # Bullish FVG
        if (
            (mss.direction == Bias.BULLISH or mss.direction == "bullish")
            and left.high < right.low
        ):
            return FvgEvent(
                direction=Bias.BULLISH,
                start_index=index - 1,
                middle_index=index,
                end_index=index + 1,
                lower_price=left.high,
                upper_price=right.low,
                midpoint=(left.high + right.low) / 2,
                candle_time=right.time,
            )

        # Bearish FVG
        if (
            (mss.direction == Bias.BEARISH or mss.direction == "bearish")
            and left.low > right.high
        ):
            return FvgEvent(
                direction=Bias.BEARISH,
                start_index=index - 1,
                middle_index=index,
                end_index=index + 1,
                lower_price=right.high,
                upper_price=left.low,
                midpoint=(right.high + left.low) / 2,
                candle_time=right.time,
            )

    return None
