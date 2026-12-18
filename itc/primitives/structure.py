from __future__ import annotations

from dataclasses import asdict

from itc.models import Bias, Pivot


def determine_bias(
    highs: list[Pivot],
    lows: list[Pivot],
) -> tuple[Bias, dict]:
    """
    Détermine le biais de structure HTF.

    Bullish :
        - Higher High
        - Higher Low

    Bearish :
        - Lower High
        - Lower Low

    Sinon :
        - Neutral
    """
    if len(highs) < 2 or len(lows) < 2:
        return (
            Bias.NEUTRAL,
            {
                "reason": "Not enough confirmed pivots."
            },
        )

    last_highs = highs[-2:]
    last_lows = lows[-2:]

    # Bullish
    if (
        last_highs[1].price > last_highs[0].price
        and
        last_lows[1].price > last_lows[0].price
    ):
        return (
            Bias.BULLISH,
            {
                "reason": "Higher High + Higher Low",
                "highs": [asdict(x) for x in last_highs],
                "lows": [asdict(x) for x in last_lows],
            },
        )

    # Bearish
    if (
        last_highs[1].price < last_highs[0].price
        and
        last_lows[1].price < last_lows[0].price
    ):
        return (
            Bias.BEARISH,
            {
                "reason": "Lower High + Lower Low",
                "highs": [asdict(x) for x in last_highs],
                "lows": [asdict(x) for x in last_lows],
            },
        )

    return (
        Bias.NEUTRAL,
        {
            "reason": "Mixed structure",
            "highs": [asdict(x) for x in last_highs],
            "lows": [asdict(x) for x in last_lows],
        },
    )
