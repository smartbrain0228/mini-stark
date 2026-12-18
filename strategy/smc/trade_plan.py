from __future__ import annotations

from strategy.models import (
    Bias,
    FvgEvent,
    SweepEvent,
    TradePlan,
    TradeSide,
)
from strategy.smc.pivots import Pivot


def build_trade_plan(
    *,
    bias: Bias,
    sweep: SweepEvent,
    fvg: FvgEvent,
    htf_highs: list[Pivot],
    htf_lows: list[Pivot],
    minimum_rr: float,
) -> TradePlan | None:
    """
    Construit le Trade Plan.

    Entry :
        Consequent Encroachment (50% du FVG)

    Stop Loss :
        Derrière le Sweep

    Take Profit :
        Prochaine liquidité HTF
        ou RR minimum.
    """

    if bias == Bias.BULLISH:

        entry = fvg.midpoint

        stop_loss = min(
            sweep.extreme_price,
            fvg.lower_price,
        )

        risk = entry - stop_loss

        if risk <= 0:
            return None

        target = next(
            (
                pivot.price
                for pivot in reversed(htf_highs)
                if pivot.price > entry
            ),
            None,
        )

        rr_target = entry + (risk * minimum_rr)

        take_profit = max(
            target or rr_target,
            rr_target,
        )

        reward = take_profit - entry

        return TradePlan(
            side=TradeSide.BUY,
            entry_price=entry,
            stop_loss=stop_loss,
            take_profit=take_profit,
            risk_per_unit=risk,
            reward_per_unit=reward,
            reward_risk_ratio=reward / risk,
        )

    if bias == Bias.BEARISH:

        entry = fvg.midpoint

        stop_loss = max(
            sweep.extreme_price,
            fvg.upper_price,
        )

        risk = stop_loss - entry

        if risk <= 0:
            return None

        target = next(
            (
                pivot.price
                for pivot in reversed(htf_lows)
                if pivot.price < entry
            ),
            None,
        )

        rr_target = entry - (risk * minimum_rr)

        take_profit = min(
            target or rr_target,
            rr_target,
        )

        reward = entry - take_profit

        return TradePlan(
            side=TradeSide.SELL,
            entry_price=entry,
            stop_loss=stop_loss,
            take_profit=take_profit,
            risk_per_unit=risk,
            reward_per_unit=reward,
            reward_risk_ratio=reward / risk,
        )

    return None