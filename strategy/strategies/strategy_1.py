from __future__ import annotations

from typing import Any

from strategy.models import (
    Bias,
    Signal,
    SignalStatus,
)
from itc.primitives.alignment import evaluate_directional_alignment
from itc.primitives.pivots import find_pivots
from itc.primitives.structure import determine_bias
from itc.primitives.zones import calculate_premium_discount
from itc.primitives.sweeps import find_sweep
from itc.primitives.mss import find_mss
from itc.primitives.fvg import find_fvg
from strategy.smc.trade_plan import build_trade_plan
from market.resolver import StrategyDataPayload


def _signal(
    *,
    status: SignalStatus,
    reason: str,
    spot_bias: Bias,
    futures_bias: Bias,
    premium_discount=None,
    sweep=None,
    mss=None,
    fvg=None,
    bos=None,
    trade_plan=None,
) -> Signal:
    return Signal(
        strategy="Strategy_1",
        status=status,
        spot_bias=spot_bias,
        futures_bias=futures_bias,
        reason=reason,
        premium_discount=premium_discount,
        sweep=sweep,
        mss=mss,
        fvg=fvg,
        bos=bos,
        trade_plan=trade_plan,
    )


async def evaluate(
    payload: StrategyDataPayload | None = None,
    settings: Any = None,
    **kwargs: Any,
) -> Signal:
    """
    Évalue la stratégie Strategy 1 à partir d'un StrategyDataPayload.
    """
    if payload is None:
        payload = kwargs.get("payload")
    if settings is None:
        settings = kwargs.get("settings")

    if payload is None:
        raise ValueError("StrategyDataPayload obligatoire pour evaluate().")

    symbol = payload.symbol
    spot_htf = payload.context_spot
    futures_htf = payload.context_futures
    liquidity_series = payload.liquidity
    structure_series = payload.structure
    entry_series = payload.entry

    if (
        not spot_htf
        or not futures_htf
        or not liquidity_series
        or not structure_series
        or not entry_series
    ):
        return _signal(
            status=SignalStatus.NO_BIAS,
            reason=f"{symbol}: données de marché insuffisantes.",
            spot_bias=Bias.NEUTRAL,
            futures_bias=Bias.NEUTRAL,
        )

    # ===========================
    # Alignement Macro Spot / Futures (Filtre commun ITC)
    # ===========================
    alignment = evaluate_directional_alignment(spot_htf, futures_htf)
    spot_bias = alignment.spot_bias
    futures_bias = alignment.futures_bias
    futures_highs = list(alignment.futures_highs)
    futures_lows = list(alignment.futures_lows)

    # Validation Spot / Futures (refuse divergences ET NEUTRAL/NEUTRAL)
    if not alignment.is_aligned:
        return _signal(
            status=SignalStatus.NO_BIAS,
            reason=f"[{symbol}] Spot et Futures ne sont pas alignés ou sont neutres.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
        )

    # ===========================
    # Premium / Discount
    # ===========================
    current_price = entry_series[-1].close
    zone = calculate_premium_discount(
        spot_htf=spot_htf,
        futures_htf=futures_htf,
        current_price=current_price,
        bias=futures_bias,
    )

    if not zone.is_valid:
        return _signal(
            status=SignalStatus.WAITING_PREMIUM_DISCOUNT,
            reason=f"[{symbol}] {zone.reason}",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            premium_discount=zone,
        )

    # ===========================
    # Liquidity Pivots & Sweep
    # ===========================
    liq_highs, liq_lows = find_pivots(
        liquidity_series
    )

    sweep = find_sweep(
        liquidity_series,
        futures_bias,
        liq_highs,
        liq_lows,
    )

    if sweep is None:
        return _signal(
            status=SignalStatus.WAITING_SWEEP,
            reason=f"[{symbol}] Aucun Liquidity Sweep détecté.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            premium_discount=zone,
        )

    # ===========================
    # Structure Pivots & MSS
    # ===========================
    if structure_series is liquidity_series:
        struct_highs, struct_lows = liq_highs, liq_lows
    else:
        struct_highs, struct_lows = find_pivots(structure_series)

    mss = find_mss(
        structure_series,
        sweep,
        struct_highs,
        struct_lows,
    )

    if mss is None:
        return _signal(
            status=SignalStatus.WAITING_MSS,
            reason=f"[{symbol}] Attente d'un Market Structure Shift.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            premium_discount=zone,
            sweep=sweep,
        )

    # ===========================
    # Entry FVG
    # ===========================
    fvg = find_fvg(
        entry_series,
        mss,
    )

    if fvg is None:
        return _signal(
            status=SignalStatus.WAITING_FVG,
            reason=f"[{symbol}] Attente d'un Fair Value Gap.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            premium_discount=zone,
            sweep=sweep,
            mss=mss,
        )

    # Validation fraîcheur & non-mitigation/invalidation du FVG
    last_idx = len(entry_series) - 1
    if last_idx - fvg.end_index > 20:
        return _signal(
            status=SignalStatus.WAITING_FVG,
            reason=f"[{symbol}] Fair Value Gap expiré (> 20 bougies).",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            premium_discount=zone,
            sweep=sweep,
            mss=mss,
        )

    for candle in entry_series[fvg.end_index + 1 :]:
        if futures_bias == Bias.BULLISH and (
            candle.close < fvg.lower_price or candle.low <= fvg.midpoint
        ):
            return _signal(
                status=SignalStatus.WAITING_FVG,
                reason=f"[{symbol}] Fair Value Gap haussier déjà mitigé ou invalidé.",
                spot_bias=spot_bias,
                futures_bias=futures_bias,
                premium_discount=zone,
                sweep=sweep,
                mss=mss,
            )
        if futures_bias == Bias.BEARISH and (
            candle.close > fvg.upper_price or candle.high >= fvg.midpoint
        ):
            return _signal(
                status=SignalStatus.WAITING_FVG,
                reason=f"[{symbol}] Fair Value Gap baissier déjà mitigé ou invalidé.",
                spot_bias=spot_bias,
                futures_bias=futures_bias,
                premium_discount=zone,
                sweep=sweep,
                mss=mss,
            )

    # ===========================
    # Trade Plan
    # ===========================
    min_rr = getattr(settings, "minimum_rr", 2.0) if settings else 2.0
    trade_plan = build_trade_plan(
        bias=futures_bias,
        sweep=sweep,
        fvg=fvg,
        htf_highs=futures_highs,
        htf_lows=futures_lows,
        minimum_rr=min_rr,
    )

    if trade_plan is None:
        return _signal(
            status=SignalStatus.NO_BIAS,
            reason=f"[{symbol}] Impossible de construire un Trade Plan valide.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            premium_discount=zone,
            sweep=sweep,
            mss=mss,
            fvg=fvg,
        )

    # ===========================
    # Signal READY
    # ===========================
    return _signal(
        status=SignalStatus.READY,
        reason=f"[{symbol}] Setup SMC prêt.",
        spot_bias=spot_bias,
        futures_bias=futures_bias,
        premium_discount=zone,
        sweep=sweep,
        mss=mss,
        fvg=fvg,
        trade_plan=trade_plan,
    )


async def analyze(
    *,
    symbol: str,
    spot_htf,
    futures_htf,
    futures_ltf,
    settings,
) -> Signal:
    """
    Adaptateur de compatibilité legacy transformant les 3 séries historiques
    en StrategyDataPayload vers l'unique moteur evaluate().
    """
    payload = StrategyDataPayload.from_legacy(
        symbol=symbol,
        spot_htf=spot_htf or [],
        futures_htf=futures_htf or [],
        futures_ltf=futures_ltf or [],
    )
    return await evaluate(payload=payload, settings=settings)
