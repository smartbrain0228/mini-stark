"""
tests/test_step6a_strategies_fixes.py

Tests ciblés hors ligne de l'Étape 6A :
- Strategy 1 : rejet NEUTRAL/NEUTRAL, fraîcheur FVG, FVG déjà mitigé/invalidé (BUY & SELL).
- Strategy 2 : retest historique consommé ne réémet jamais READY, retest actuel READY,
  invalidation du Breaker, expiration 20 bougies, alignement des index sur séries LTF
  distinctes, absence de lookahead bias.
"""

from __future__ import annotations

import pytest

from itc.models import BreakerBlock, BreakerBlockStatus
from market.candles import Candle
from market.resolver import StrategyDataPayload
from strategy.models import Bias, MssEvent, SignalStatus
from strategy.strategies import strategy_1, strategy_2
from tests.test_step1_baseline_parity import (
    build_bullish_htf_series,
    build_strategy_1_ltf_ready_series,
    build_strategy_2_ltf_series,
)


def _c(t: int, o: float, h: float, l: float, c: float, v: float = 100.0) -> Candle:
    return Candle(time=t, open=o, high=h, low=l, close=c, volume=v)


def _flat_neutral_htf() -> list[Candle]:
    return [_c(i * 900, 100.0, 101.0, 99.0, 100.0) for i in range(12)]


# 1. Strategy 1 : NEUTRAL / NEUTRAL explicitement refusé
@pytest.mark.asyncio
async def test_strategy_1_rejects_neutral_neutral_alignment() -> None:
    neutral = _flat_neutral_htf()
    payload = StrategyDataPayload.from_legacy(
        symbol="BTCUSDT",
        spot_htf=neutral,
        futures_htf=neutral,
        futures_ltf=build_strategy_1_ltf_ready_series(neutral[-1].time),
    )
    sig = await strategy_1.evaluate(payload=payload)
    assert sig.status == SignalStatus.NO_BIAS
    assert sig.spot_bias == Bias.NEUTRAL
    assert sig.futures_bias == Bias.NEUTRAL


# 2. Strategy 1 : FVG déjà mitigé (BUY) -> WAITING_FVG
@pytest.mark.asyncio
async def test_strategy_1_rejects_mitigated_fvg_buy() -> None:
    htf = build_bullish_htf_series()
    ltf = list(build_strategy_1_ltf_ready_series(htf[-1].time))
    # Baseline prête ?
    base_sig = await strategy_1.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=htf, futures_htf=htf, futures_ltf=ltf
        )
    )
    assert base_sig.status == SignalStatus.READY
    assert base_sig.fvg is not None

    # Ajout d'une bougie qui traverse largement le midpoint du FVG vers le bas
    last_t = ltf[-1].time
    mitigated_ltf = ltf + [_c(last_t + 60, base_sig.fvg.midpoint + 1.0, base_sig.fvg.midpoint + 1.5, base_sig.fvg.lower_price - 1.0, base_sig.fvg.lower_price - 0.5)]
    sig = await strategy_1.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=htf, futures_htf=htf, futures_ltf=mitigated_ltf
        )
    )
    assert sig.status == SignalStatus.WAITING_FVG
    assert "mitigé" in sig.reason.lower() or "invalidé" in sig.reason.lower()


# 3. Strategy 1 : FVG expiré (> 20 bougies) -> WAITING_FVG
@pytest.mark.asyncio
async def test_strategy_1_rejects_stale_fvg_over_20_candles() -> None:
    htf = build_bullish_htf_series()
    ltf = list(build_strategy_1_ltf_ready_series(htf[-1].time))
    base_sig = await strategy_1.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=htf, futures_htf=htf, futures_ltf=ltf
        )
    )
    assert base_sig.status == SignalStatus.READY
    assert base_sig.fvg is not None

    # 21 bougies au-dessus du FVG (sans mitigation) => expiré (> 20 bougies)
    high_px = base_sig.fvg.upper_price + 10.0
    last_t = ltf[-1].time
    stale_ltf = ltf + [_c(last_t + (i + 1) * 60, high_px, high_px + 1.0, high_px - 0.5, high_px + 0.2) for i in range(21)]
    sig = await strategy_1.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=htf, futures_htf=htf, futures_ltf=stale_ltf
        )
    )
    assert sig.status == SignalStatus.WAITING_FVG
    assert "expiré" in sig.reason.lower()


# 4. Strategy 2 : retest sur bougie actuelle -> READY ; bougie suivante -> NO_BIAS (jamais de réémission)
@pytest.mark.asyncio
async def test_strategy_2_ready_only_on_current_retest_candle_not_historical() -> None:
    htf = build_bullish_htf_series()
    ltf_ready = list(build_strategy_2_ltf_series(htf[-1].time, mode="ready"))

    sig_ready = await strategy_2.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=htf, futures_htf=htf, futures_ltf=ltf_ready
        )
    )
    assert sig_ready.status == SignalStatus.READY
    assert sig_ready.fvg is not None

    # Ajout d'une nouvelle bougie clôturée après le retest (sans invalidation) :
    # le retest est désormais HISTORIQUE et ne doit plus produire READY !
    last_c = ltf_ready[-1]
    ltf_after = ltf_ready + [
        _c(last_c.time + 60, last_c.close, last_c.close + 1.0, last_c.close - 0.2, last_c.close + 0.5)
    ]
    sig_after = await strategy_2.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=htf, futures_htf=htf, futures_ltf=ltf_after
        )
    )
    assert sig_after.status == SignalStatus.NO_BIAS
    assert "historique" in sig_after.reason.lower()


# 5. Strategy 2 : absence de lookahead bias (préfixe avant retest => WAITING_FVG)
@pytest.mark.asyncio
async def test_strategy_2_no_lookahead_before_retest() -> None:
    htf = build_bullish_htf_series()
    ltf_ready = list(build_strategy_2_ltf_series(htf[-1].time, mode="ready"))
    ltf_before = ltf_ready[:-1]

    sig_before = await strategy_2.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=htf, futures_htf=htf, futures_ltf=ltf_before
        )
    )
    assert sig_before.status in (SignalStatus.WAITING_FVG, SignalStatus.WAITING_MSS)
    assert sig_before.status != SignalStatus.READY


# 6. Strategy 2 : invalidation du Breaker et expiration 20 bougies préservées
@pytest.mark.asyncio
async def test_strategy_2_invalidation_and_expiration_preserved() -> None:
    htf = build_bullish_htf_series()

    sig_inv = await strategy_2.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=htf, futures_htf=htf, futures_ltf=build_strategy_2_ltf_series(htf[-1].time, mode="invalidated")
        )
    )
    assert sig_inv.status in (SignalStatus.NO_BIAS, SignalStatus.WAITING_MSS)
    assert sig_inv.status != SignalStatus.READY

    sig_exp = await strategy_2.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=htf, futures_htf=htf, futures_ltf=build_strategy_2_ltf_series(htf[-1].time, mode="expired")
        )
    )
    assert sig_exp.status == SignalStatus.NO_BIAS


# 7. Strategy 2 : alignement temporel des index lorsque structure_series != entry_series
def test_select_breaker_fvg_aligns_indices_for_distinct_ltf_series() -> None:
    # structure_series : bougies décalées (indices 0..4, temps 1000..1240)
    structure_series = [
        _c(1000 + i * 60, 100.0, 102.0, 99.0, 101.0) for i in range(5)
    ]
    # entry_series : commence plus tôt (temps 400..1360) -> mêmes temps à des indices DIFFÉRENTS (+10) !
    entry_series = [_c(400 + i * 60, 99.0, 100.0, 98.0, 99.5) for i in range(10)]
    # FVG haussier exactement à t=1120..1240 (indices 12..14 dans entry_series)
    entry_series += [
        _c(1000, 100.0, 101.0, 99.0, 100.5),   # idx 10
        _c(1060, 100.5, 102.0, 100.0, 101.5),  # idx 11
        _c(1120, 101.5, 102.0, 101.0, 101.8),  # idx 12 (left.high = 102.0)
        _c(1180, 101.8, 106.0, 101.5, 105.5),  # idx 13 (middle)
        _c(1240, 105.5, 107.0, 104.0, 106.5),  # idx 14 (right.low = 104.0 > 102.0 => FVG!)
    ]

    mss = MssEvent(
        direction=Bias.BULLISH,
        pivot_index=1,
        pivot_price=101.5,
        candle_index=2,  # index dans structure_series (t=1120)
        candle_time=1120,
        close_price=105.5,
    )
    breaker = BreakerBlock(
        direction=Bias.BULLISH,
        status=BreakerBlockStatus.ACTIVE,
        source_ob=None,  # type: ignore[arg-type]
        confirmation_index=3,  # index dans structure_series (t=1180)
        confirmation_time=1180,
        high=102.0,
        low=99.0,
        opposite_bos=None,  # type: ignore[arg-type]
    )

    fvg = strategy_2.select_breaker_fvg(
        candles=entry_series,
        mss=mss,
        breaker=breaker,
        structure_series=structure_series,
    )
    assert fvg is not None
    assert fvg.direction == Bias.BULLISH
    assert fvg.end_index == 14
    assert fvg.candle_time == 1240
