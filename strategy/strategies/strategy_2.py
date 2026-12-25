from __future__ import annotations

from typing import Any

from market.candles import Candle
from market.resolver import StrategyDataPayload
from strategy.models import (
    Bias,
    FvgEvent,
    MssEvent,
    Signal,
    SignalStatus,
    SweepEvent,
    TradePlan,
    TradeSide,
)
from itc.models import BreakerBlock, BreakerBlockStatus
from itc.primitives.alignment import evaluate_directional_alignment
from itc.primitives.pivots import find_pivots
from itc.primitives.sweeps import find_sweep
from itc.primitives.mss import find_mss
from itc.primitives.order_block import find_order_block
from itc.primitives.breaker_block import find_breaker_block


def _signal(
    *,
    status: SignalStatus,
    reason: str,
    spot_bias: Bias,
    futures_bias: Bias,
    sweep: SweepEvent | None = None,
    mss: MssEvent | None = None,
    fvg: FvgEvent | None = None,
    trade_plan: TradePlan | None = None,
) -> Signal:
    return Signal(
        strategy="Strategy_2",
        status=status,
        spot_bias=spot_bias,
        futures_bias=futures_bias,
        reason=reason,
        premium_discount=None,
        sweep=sweep,
        mss=mss,
        fvg=fvg,
        bos=None,
        trade_plan=trade_plan,
    )


def select_breaker_fvg(
    candles: list[Candle],
    mss: MssEvent,
    breaker: BreakerBlock,
    structure_series: list[Candle] | None = None,
) -> FvgEvent | None:
    """
    Sélectionne le FVG associé au Breaker Block selon S2-SPEC-1.6.

    Si `structure_series` est distincte de `candles` (entry_series), aligne
    les bornes temporelles `mss.candle_time` et `breaker.confirmation_time`
    sur les indices correspondants de `candles` pour éviter tout décalage d'index.
    """
    if breaker.status != BreakerBlockStatus.ACTIVE:
        return None

    if structure_series is not None and structure_series is not candles:
        mss_time = mss.candle_time
        conf_time = breaker.confirmation_time
        mss_idx = next(
            (i for i, c in enumerate(candles) if c.time >= mss_time),
            len(candles),
        )
        conf_idx = next(
            (i for i, c in enumerate(candles) if c.time >= conf_time),
            len(candles),
        )
    else:
        mss_idx = mss.candle_index
        conf_idx = breaker.confirmation_index

    min_end = max(mss_idx, conf_idx - 1)
    max_end = conf_idx + 2

    if min_end > max_end:
        return None

    candidates: list[FvgEvent] = []

    for end_index in range(min_end, max_end + 1):
        if end_index - 2 < 0 or end_index >= len(candles):
            continue

        left = candles[end_index - 2]
        middle = candles[end_index - 1]
        right = candles[end_index]

        if breaker.direction == Bias.BEARISH:
            if left.low > right.high:
                midpoint = (right.high + left.low) / 2.0
                if midpoint < breaker.high:
                    candidates.append(
                        FvgEvent(
                            direction=Bias.BEARISH,
                            start_index=end_index - 2,
                            middle_index=end_index - 1,
                            end_index=end_index,
                            lower_price=right.high,
                            upper_price=left.low,
                            midpoint=midpoint,
                            candle_time=right.time,
                        )
                    )
        elif breaker.direction == Bias.BULLISH:
            if left.high < right.low:
                midpoint = (left.high + right.low) / 2.0
                if midpoint > breaker.low:
                    candidates.append(
                        FvgEvent(
                            direction=Bias.BULLISH,
                            start_index=end_index - 2,
                            middle_index=end_index - 1,
                            end_index=end_index,
                            lower_price=left.high,
                            upper_price=right.low,
                            midpoint=midpoint,
                            candle_time=right.time,
                        )
                    )

    if not candidates:
        return None

    candidates.sort(
        key=lambda c: (abs(c.end_index - breaker.confirmation_index), c.start_index)
    )
    return candidates[0]


async def evaluate(
    payload: StrategyDataPayload | None = None,
    settings: Any = None,
    **kwargs: Any,
) -> Signal:
    """
    Évalue Strategy 2 (Sweep -> MSS -> Breaker Block -> FVG -> Retest -> Trade Plan).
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

    # 1. Macro Bias (Spot & Futures HTF) via filtre commun ITC
    alignment = evaluate_directional_alignment(spot_htf, futures_htf)
    spot_bias = alignment.spot_bias
    futures_bias = alignment.futures_bias
    futures_highs = list(alignment.futures_highs)
    futures_lows = list(alignment.futures_lows)

    if not alignment.is_aligned:
        return _signal(
            status=SignalStatus.NO_BIAS,
            reason=f"[{symbol}] Spot et Futures ne sont pas alignés ou neutres.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
        )

    # 2. Liquidity Sweep
    liq_highs, liq_lows = find_pivots(liquidity_series)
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
        )

    # 3. Market Structure Shift (MSS)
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
            sweep=sweep,
        )

    # 4. Breaker Block (Invalidation d'un Order Block de polarité opposée)
    source_ob_bias = Bias.BEARISH if futures_bias == Bias.BULLISH else Bias.BULLISH
    source_ob = find_order_block(
        candles=structure_series,
        bias=source_ob_bias,
        highs=struct_highs,
        lows=struct_lows,
    )

    if source_ob is None:
        return _signal(
            status=SignalStatus.WAITING_MSS,
            reason=f"[{symbol}] Order Block source absent ou non confirmé.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            sweep=sweep,
            mss=mss,
        )

    breaker = find_breaker_block(
        candles=structure_series,
        source_ob=source_ob,
        highs=struct_highs,
        lows=struct_lows,
    )

    if breaker is None or breaker.status != BreakerBlockStatus.ACTIVE:
        return _signal(
            status=SignalStatus.WAITING_MSS,
            reason=f"[{symbol}] Breaker Block non activé.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            sweep=sweep,
            mss=mss,
        )

    # 5. Sélection causale du FVG associé au Breaker
    fvg = select_breaker_fvg(
        candles=entry_series,
        mss=mss,
        breaker=breaker,
        structure_series=structure_series,
    )

    if fvg is None:
        return _signal(
            status=SignalStatus.WAITING_FVG,
            reason=f"[{symbol}] Aucun FVG valide associé au Breaker.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            sweep=sweep,
            mss=mss,
        )

    # 6. Armement et éligibilité causale du retest
    if structure_series is entry_series:
        arm_idx = max(breaker.confirmation_index, fvg.end_index)
        eligible_idx = arm_idx + 1
    else:
        arm_time = max(breaker.confirmation_time, fvg.candle_time)
        eligible_idx = next(
            (idx for idx, c in enumerate(entry_series) if c.time > arm_time),
            len(entry_series),
        )
        arm_idx = eligible_idx - 1

    if eligible_idx >= len(entry_series):
        return _signal(
            status=SignalStatus.WAITING_FVG,
            reason=f"[{symbol}] Setup armé à la clôture de la bougie {arm_idx}, en attente de la première bougie admissible.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            sweep=sweep,
            mss=mss,
            fvg=fvg,
        )

    # Scan du retest post-armement (causal : READY uniquement sur la dernière bougie clôturée)
    last_idx = len(entry_series) - 1
    retest_found = False
    retest_candle_idx: int | None = None

    for idx in range(eligible_idx, len(entry_series)):
        # Vérification expiration (> 20 bougies après l'armement)
        if idx - arm_idx > 20:
            return _signal(
                status=SignalStatus.NO_BIAS,
                reason=f"[{symbol}] Setup expiré après 20 bougies sans retest.",
                spot_bias=spot_bias,
                futures_bias=futures_bias,
                sweep=sweep,
                mss=mss,
                fvg=fvg,
            )

        c = entry_series[idx]

        # Vérification invalidation du Breaker
        if breaker.direction == Bias.BEARISH and c.close > breaker.high:
            return _signal(
                status=SignalStatus.NO_BIAS,
                reason=f"[{symbol}] Breaker invalidé par clôture au-dessus de {breaker.high}.",
                spot_bias=spot_bias,
                futures_bias=futures_bias,
                sweep=sweep,
                mss=mss,
                fvg=fvg,
            )
        elif breaker.direction == Bias.BULLISH and c.close < breaker.low:
            return _signal(
                status=SignalStatus.NO_BIAS,
                reason=f"[{symbol}] Breaker invalidé par clôture sous {breaker.low}.",
                spot_bias=spot_bias,
                futures_bias=futures_bias,
                sweep=sweep,
                mss=mss,
                fvg=fvg,
            )

        # Détection du premier retest du midpoint
        if not retest_found:
            if breaker.direction == Bias.BEARISH and c.high >= fvg.midpoint:
                retest_found = True
                retest_candle_idx = idx
            elif breaker.direction == Bias.BULLISH and c.low <= fvg.midpoint:
                retest_found = True
                retest_candle_idx = idx

    if not retest_found:
        return _signal(
            status=SignalStatus.WAITING_FVG,
            reason=f"[{symbol}] Setup armé, en attente du retest du midpoint ({fvg.midpoint}).",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            sweep=sweep,
            mss=mss,
            fvg=fvg,
        )

    # Interdit de réémettre READY à partir d'un retest historique déjà consommé
    if retest_candle_idx != last_idx:
        return _signal(
            status=SignalStatus.NO_BIAS,
            reason=f"[{symbol}] Retest historique déjà consommé à la bougie {retest_candle_idx} (bougie actuelle {last_idx}).",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            sweep=sweep,
            mss=mss,
            fvg=fvg,
        )

    # 7. Construction du Trade Plan
    entry_price = fvg.midpoint
    arm_time = max(breaker.confirmation_time, fvg.candle_time)

    if futures_bias == Bias.BEARISH:
        stop_loss = breaker.high
        risk = stop_loss - entry_price

        # Cible contextuelle : plus proche Swing Low contextuel confirmé avant l'armement sous l'entrée
        context_lows = [
            low for low in futures_lows
            if low.time <= arm_time and low.price < entry_price
        ]
        if not context_lows:
            return _signal(
                status=SignalStatus.NO_BIAS,
                reason=f"[{symbol}] Aucun pivot contextuel TP disponible sous l'entrée.",
                spot_bias=spot_bias,
                futures_bias=futures_bias,
                sweep=sweep,
                mss=mss,
                fvg=fvg,
            )

        take_profit = max(context_lows, key=lambda l: l.price).price
        reward = entry_price - take_profit

    else:
        stop_loss = breaker.low
        risk = entry_price - stop_loss

        # Cible contextuelle : plus proche Swing High contextuel confirmé avant l'armement au-dessus de l'entrée
        context_highs = [
            high for high in futures_highs
            if high.time <= arm_time and high.price > entry_price
        ]
        if not context_highs:
            return _signal(
                status=SignalStatus.NO_BIAS,
                reason=f"[{symbol}] Aucun pivot contextuel TP disponible au-dessus de l'entrée.",
                spot_bias=spot_bias,
                futures_bias=futures_bias,
                sweep=sweep,
                mss=mss,
                fvg=fvg,
            )

        take_profit = min(context_highs, key=lambda h: h.price).price
        reward = take_profit - entry_price

    if risk <= 0:
        return _signal(
            status=SignalStatus.NO_BIAS,
            reason=f"[{symbol}] STOP_LOSS_INVALID: risque non strictement positif ({risk}).",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            sweep=sweep,
            mss=mss,
            fvg=fvg,
        )

    if reward <= 0:
        return _signal(
            status=SignalStatus.NO_BIAS,
            reason=f"[{symbol}] TAKE_PROFIT_INVALID: gain non strictement positif ({reward}).",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            sweep=sweep,
            mss=mss,
            fvg=fvg,
        )

    rr = reward / risk
    min_rr = getattr(settings, "minimum_rr", 2.0) if settings else 2.0

    if rr < min_rr:
        return _signal(
            status=SignalStatus.NO_BIAS,
            reason=f"[{symbol}] INSUFFICIENT_RR: ratio {rr:.2f} < minimum {min_rr}.",
            spot_bias=spot_bias,
            futures_bias=futures_bias,
            sweep=sweep,
            mss=mss,
            fvg=fvg,
        )

    trade_plan = TradePlan(
        side=TradeSide.SELL if futures_bias == Bias.BEARISH else TradeSide.BUY,
        entry_price=entry_price,
        stop_loss=stop_loss,
        take_profit=take_profit,
        risk_per_unit=risk,
        reward_per_unit=reward,
        reward_risk_ratio=rr,
    )

    return _signal(
        status=SignalStatus.READY,
        reason=f"[{symbol}] Setup Strategy 2 prêt.",
        spot_bias=spot_bias,
        futures_bias=futures_bias,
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
