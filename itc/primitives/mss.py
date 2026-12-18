from __future__ import annotations

from market.candles import Candle
from itc.models import Bias, MssEvent, Pivot, SweepEvent


def find_mss(
    candles: list[Candle],
    sweep: SweepEvent,
    highs: list[Pivot],
    lows: list[Pivot],
) -> MssEvent | None:
    """
    Market Structure Shift (MSS)

    Bullish :
        Après un sweep vendeur, attendre une clôture
        au-dessus du dernier Swing High confirmé avant le sweep.

    Bearish :
        Après un sweep acheteur, attendre une clôture
        sous le dernier Swing Low confirmé avant le sweep.
    """
    if sweep.direction == Bias.BULLISH or sweep.direction == "bullish":
        # Dernier swing high avant le sweep
        reference = None
        for pivot in reversed(highs):
            if pivot.index < sweep.candle_index:
                reference = pivot
                break

        if reference is None:
            return None

        for index in range(sweep.candle_index + 1, len(candles)):
            candle = candles[index]
            if candle.close > reference.price:
                return MssEvent(
                    direction=Bias.BULLISH,
                    pivot_index=reference.index,
                    pivot_price=reference.price,
                    candle_index=index,
                    candle_time=candle.time,
                    close_price=candle.close,
                )

    else:
        # Dernier swing low avant le sweep
        reference = None
        for pivot in reversed(lows):
            if pivot.index < sweep.candle_index:
                reference = pivot
                break

        if reference is None:
            return None

        for index in range(sweep.candle_index + 1, len(candles)):
            candle = candles[index]
            if candle.close < reference.price:
                return MssEvent(
                    direction=Bias.BEARISH,
                    pivot_index=reference.index,
                    pivot_price=reference.price,
                    candle_index=index,
                    candle_time=candle.time,
                    close_price=candle.close,
                )

    return None
