"""
tests/test_step1_baseline_parity.py

Suite de tests de parité de référence (Étape 1 — Plan de simplification Mini-Stark).
Mesure et fige le comportement exact actuel de :
1. Primitives ITC/SMC (pivots, structure HH/HL/LH/LL, alignement Spot/Futures,
   Premium/Discount, Sweep, MSS, BOS, FVG + midpoint CE, Displacement, Order Block, Breaker Block).
2. Strategy_1 (tous les états intermédiaires + setup READY Bullish/Bearish + TradePlan).
3. Strategy_2 (Sweep -> MSS -> Order Block -> Breaker Block -> FVG -> Retest + invalidation + expiration 20 bougies).
4. RiskManager actif (FIXED & PERCENTAGE, plafonds capital_max & leverage_max, CapitalException)
   et OkxRiskSizingAdapter (quantification Decimal exacte des contrats SWAP, arrondi conservateur tickSz, rejet float).
5. PaperExecutionEngine + SqlitePaperRepository (isolation 100 % locale, idempotence, fill LIMIT,
   priorité conservatrice STOP_LOSS si SL+TP touchés sur la même bougie, TAKE_PROFIT, frais, PnL net/brut,
   persistance SQLite WAL et restauration après redémarrage).
6. Verrous multicouches anti-LIVE (OkxFuturesGateway, OkxPrivateWebSocketClient, OrderIdentity,
   ExecutionEngine, TradeManager).

ZÉRO APPEL RÉSEAU. ZÉRO ORDRE OKX. ZÉRO ORDRE LIVE.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile
from config.trading_mode import TradingEnvironment
from core.models.slot import Slot
from core.models.slot_config import SlotConfig
from core.slot_registry import get_slot
from execution.execution_engine import ExecutionEngine
from execution.okx_sizing_adapter import (
    OkxRiskSizingAdapter,
    OkxSizingFloatError,
    OkxLeverageExceededError,
)
from execution.position_manager import PositionManager
from execution.risk_manager import (
    CapitalException,
    CapitalFailureReason,
    RiskManager,
)
from execution.trade_manager import TradeManager
from itc.models import (
    Bias as ItcBias,
    BreakerBlockStatus,
    OrderBlockStatus,
    Zone as ItcZone,
)
from itc.primitives.alignment import evaluate_directional_alignment
from itc.primitives.bos import find_bos
from itc.primitives.breaker_block import find_breaker_block
from itc.primitives.displacement import find_displacement
from itc.primitives.fvg import find_fvg
from itc.primitives.mss import find_mss
from itc.primitives.order_block import find_order_block
from itc.primitives.pivots import find_pivots
from itc.primitives.structure import determine_bias
from itc.primitives.sweeps import find_sweep
from itc.primitives.zones import calculate_premium_discount
from market.candles import Candle
from market.okx_futures_gateway import (
    OkxDemoConfigError,
    OkxFuturesGateway,
    OkxLiveModeForbiddenError,
)
from market.okx_instruments import OkxMinSizeError, OkxSwapInstrument
from market.okx_order_lifecycle import OkxLifecycleSecurityError, OrderIdentity
from market.okx_private_ws import OkxPrivateWebSocketClient
from market.resolver import StrategyDataPayload
from paper.execution_engine import PaperExecutionEngine
from paper.fees import PAPER_ENTRY_FEE_RATE, PAPER_EXIT_FEE_RATE, fee
from paper.models import (
    ExitReason,
    VirtualBalance,
    VirtualOrderStatus,
    VirtualPositionStatus,
)
from paper.sqlite_repository import SqlitePaperRepository
from strategy.models import (
    Bias as StratBias,
    SignalStatus,
    TradePlan,
    TradeSide,
)
from strategy.smc.trade_plan import build_trade_plan
from strategy.strategies import strategy_1, strategy_2
from strategy.strategy_engine import StrategyEngine


# ==============================================================================
# Helpers de construction de bougies synthétiques déterministes
# ==============================================================================

HOUR_MS = 3_600_000
M5_MS = 300_000
BASE_TS = 1_700_000_000_000


def make_candle(
    idx: int,
    open_p: float,
    high_p: float,
    low_p: float,
    close_p: float,
    *,
    step_ms: int = M5_MS,
    base_ts: int = BASE_TS,
    volume: float = 100.0,
) -> Candle:
    return Candle(
        time=base_ts + idx * step_ms,
        open=open_p,
        high=high_p,
        low=low_p,
        close=close_p,
        volume=volume,
    )


def build_bullish_htf_series(base_ts: int = BASE_TS) -> list[Candle]:
    """
    Construit 13 bougies 1H avec 2 Swing Lows croissants (HL: 100 -> 110)
    et 2 Swing Highs croissants (HH: 150 -> 200) confirmés avec window=2.
    Range global : Low = 100.0, High = 200.0 -> Midpoint = 150.0.
    Tout prix < 150.0 est donc en zone DISCOUNT.
    """
    specs = [
        # idx, open, high, low, close
        (0, 112.0, 118.0, 108.0, 115.0),
        (1, 115.0, 116.0, 105.0, 107.0),
        (2, 107.0, 114.0, 100.0, 112.0),  # Swing Low #1 = 100.0 (idx 2)
        (3, 112.0, 130.0, 108.0, 128.0),
        (4, 128.0, 150.0, 125.0, 145.0),  # Swing High #1 = 150.0 (idx 4)
        (5, 145.0, 142.0, 122.0, 125.0),
        (6, 125.0, 126.0, 110.0, 120.0),  # Swing Low #2 (HL) = 110.0 (idx 6)
        (7, 120.0, 148.0, 118.0, 145.0),
        (8, 145.0, 175.0, 142.0, 170.0),
        (9, 170.0, 200.0, 168.0, 192.0),  # Swing High #2 (HH) = 200.0 (idx 9)
        (10, 192.0, 185.0, 155.0, 160.0),
        (11, 160.0, 162.0, 132.0, 135.0),  # Confirme idx 9 (window=2) et ramène en Discount (< 150)
        (12, 135.0, 138.0, 124.0, 128.0),
    ]
    return [
        make_candle(i, o, h, l, c, step_ms=HOUR_MS, base_ts=base_ts)
        for (i, o, h, l, c) in specs
    ]


def build_bearish_htf_series(base_ts: int = BASE_TS) -> list[Candle]:
    """
    Construit 13 bougies 1H avec Lower Highs (200 -> 185) et Lower Lows (140 -> 100).
    Range global : Low = 100.0, High = 200.0 -> Midpoint = 150.0.
    Tout prix > 150.0 est en zone PREMIUM.
    """
    specs = [
        (0, 180.0, 188.0, 172.0, 185.0),
        (1, 185.0, 192.0, 178.0, 190.0),
        (2, 190.0, 200.0, 182.0, 184.0),  # Swing High #1 = 200.0 (idx 2)
        (3, 184.0, 186.0, 155.0, 158.0),
        (4, 158.0, 162.0, 140.0, 152.0),  # Swing Low #1 = 140.0 (idx 4)
        (5, 152.0, 172.0, 150.0, 170.0),
        (6, 170.0, 185.0, 166.0, 168.0),  # Swing High #2 (LH) = 185.0 (idx 6)
        (7, 168.0, 170.0, 135.0, 138.0),
        (8, 138.0, 142.0, 115.0, 118.0),
        (9, 118.0, 125.0, 100.0, 112.0),  # Swing Low #2 (LL) = 100.0 (idx 9)
        (10, 112.0, 145.0, 110.0, 142.0),
        (11, 142.0, 165.0, 138.0, 162.0),  # Confirme idx 9 et ramène en Premium (> 150)
        (12, 162.0, 172.0, 158.0, 168.0),
    ]
    return [
        make_candle(i, o, h, l, c, step_ms=HOUR_MS, base_ts=base_ts)
        for (i, o, h, l, c) in specs
    ]


def build_strategy_1_ltf_ready_series(end_ts: int) -> list[Candle]:
    """
    Série LTF 5m alignée sur la fin de la série HTF haussière (tous prix < 150 -> Discount) :
    - Swing Low à idx 2 : low = 120.0
    - Swing High à idx 5 : high = 130.0 (dernier Swing High avant le sweep)
    - Sweep haussier à idx 8 : mèche low = 118.0 (< 120.0) et close = 122.0 (> 120.0)
    - Impulsion & MSS haussier à idx 9 : close = 134.0 (> 130.0), high = 135.0
      avec left (idx 8) high = 123.0
    - Bougie idx 10 : low = 129.0 (> 123.0) -> FVG haussier [123.0, 129.0], midpoint (CE) = 126.0,
      close = 136.0 (< 150.0 -> toujours en Discount !).
    """
    n = 11
    start_ts = end_ts - (n - 1) * M5_MS
    specs = [
        (0, 125.0, 127.0, 123.0, 124.0),
        (1, 124.0, 126.0, 122.0, 123.0),
        (2, 123.0, 125.0, 120.0, 124.0),  # Swing Low = 120.0
        (3, 124.0, 127.0, 122.0, 126.0),
        (4, 126.0, 128.0, 123.0, 127.0),
        (5, 127.0, 130.0, 125.0, 128.0),  # Swing High = 130.0
        (6, 128.0, 129.0, 124.0, 125.0),
        (7, 125.0, 127.0, 122.0, 123.0),
        (8, 123.0, 123.0, 118.0, 122.0),  # Sweep du Swing Low 120.0 (low=118, close=122)
        (9, 122.0, 135.0, 122.0, 134.0),  # MSS au-dessus de 130.0 (close=134)
        (10, 134.0, 138.0, 129.0, 136.0),  # FVG entre idx 8 (high=123) et idx 10 (low=129) -> CE=126.0
    ]
    return [
        make_candle(i, o, h, l, c, step_ms=M5_MS, base_ts=start_ts)
        for (i, o, h, l, c) in specs
    ]


def build_strategy_2_ltf_series(end_ts: int, *, mode: str = "ready") -> list[Candle]:
    """
    Série LTF 5m déterministe pour Strategy 2 (biais HTF BULLISH) :
    1. Pivots initiaux :
       - Swing High #1 à idx 2 : high = 132.0
       - Swing Low #1 à idx 5 : low = 122.0 (corps modérés ~2.0 autour de 125)
       - Swing High #2 à idx 7 : high = 131.0 (bougie haussière : open=127, high=131, low=126, close=130 -> futur Bearish OB !)
    2. Bougie idx 8 : Displacement BAISSIER + BOS baissier sous Swing Low #1 (122.0) + Sweep haussier ?
       Séparons proprement :
       - idx 7 (Bullish candle = candidate Bearish OB) : open=127.0, high=130.0, low=126.0, close=129.5
         (C'est aussi un Swing High = 130.0 si idx 5,6,8,9 ont high < 130.0 !)
       - idx 8 (Displacement Bearish + BOS sous 122.0) : open=129.0, high=129.2, low=119.0, close=119.5
         body=9.5, range=10.2 (body_ratio=0.93 >= 0.6, lower_wick=0.5/10.2=0.049 <= 0.25, médiane passée ~2.0 -> rel_strength > 4).
         Clôture 119.5 < Swing Low 122.0 -> Bearish OB [126.0, 130.0] CONFIRMÉ à idx 8 !
       - idx 9 : rebond léger open=119.5, high=124.0, low=119.2, close=123.0
       - idx 10 : Swing Low #2 à low = 118.0 (open=123.0, high=123.5, low=118.0, close=121.0)
       - idx 11 : open=121.0, high=124.5, low=120.0, close=123.5
       - idx 12 : open=123.5, high=125.0, low=121.0, close=124.0 (confirme Swing Low #2 = 118.0 à idx 10)
       - idx 13 (Liquidity Sweep haussier sur Swing Low #2 = 118.0) :
         open=124.0, high=124.5, low=116.5 (< 118.0), close=121.5 (> 118.0)
       - idx 14 (Invalidation du Bearish OB [126, 130] + MSS + Opposite BOS haussier au-dessus du Swing High idx 7 = 130.0) :
         open=121.5, high=136.0, low=121.5, close=135.5 (> 130.0).
         -> Bearish OB invalidé à idx 14 ET BOS haussier à idx 14 -> Bullish Breaker Block [126.0, 130.0] ACTIVE à idx 14 !
         -> MSS haussier confirmé à idx 14 (au-dessus de 130.0) !
       - idx 15 : open=135.5, high=142.0, low=133.0, close=141.0
         -> FVG haussier (idx 13 high=124.5 < idx 15 low=133.0) : end_index=15 (dans [14, 16]),
            lower=124.5, upper=133.0, midpoint = 128.75 (> breaker.low 126.0 -> risque = 128.75 - 126.0 = 2.75 > 0 !).
            Armement à arm_idx = max(14, 15) = 15, éligible dès idx 16 !
    """
    base_specs = [
        (0, 126.0, 128.5, 125.0, 128.0),
        (1, 128.0, 129.5, 126.5, 129.0),
        (2, 129.0, 132.0, 127.0, 127.5),  # Swing High #0 = 132.0 (sera dépassé à idx 14 par close=135.5 !)
        (3, 127.5, 128.0, 124.5, 125.5),
        (4, 125.5, 126.5, 123.5, 124.0),
        (5, 124.0, 125.0, 122.0, 124.5),  # Swing Low #1 = 122.0
        (6, 124.5, 127.5, 124.0, 127.0),
        (7, 127.0, 130.0, 126.0, 129.5),  # Swing High #1 = 130.0 & Bullish source candle for Bearish OB [126, 130]
        (8, 129.0, 129.2, 119.0, 119.5),  # Bearish Displacement + Bearish BOS (< 122.0) -> confirms Bearish OB
        (9, 119.5, 124.0, 119.2, 123.0),
        (10, 123.0, 123.5, 118.0, 121.0),  # Swing Low #2 = 118.0
        (11, 121.0, 124.5, 120.0, 123.5),
        (12, 123.5, 125.0, 121.0, 124.0),  # Confirms Swing Low #2 = 118.0
        (13, 124.0, 124.5, 116.5, 121.5),  # Bullish Sweep of 118.0 (low=116.5, close=121.5)
        (14, 121.5, 136.0, 121.5, 135.5),  # MSS (>130) + Invalidates Bearish OB (>130) + Bullish BOS (>130) -> Breaker ACTIVE
        (15, 135.5, 142.0, 133.0, 141.0),  # Bullish FVG (idx 13 high=124.5, idx 15 low=133.0 -> midpoint=128.75)
    ]

    if mode == "armed_waiting_retest":
        # Bougie idx 16 reste au-dessus du midpoint 128.75 sans le retester
        base_specs.append((16, 141.0, 143.0, 134.0, 140.0))
    elif mode == "ready":
        # Bougie idx 16 reteste le midpoint 128.75 (low=128.0 <= 128.75) tout en clôturant >= breaker.low (126.0)
        base_specs.append((16, 141.0, 141.5, 128.0, 134.0))
    elif mode == "invalidated":
        # Bougie idx 16 clôture sous breaker.low (126.0) -> invalidation du Breaker
        base_specs.append((16, 141.0, 141.5, 124.0, 125.0))
    elif mode == "expired":
        # 21 bougies après arm_idx=15 sans jamais toucher 128.75 (idx 16..36 -> idx 36 - 15 = 21 > 20)
        for k in range(16, 37):
            base_specs.append((k, 140.0, 142.0, 135.0, 140.5))

    n = len(base_specs)
    # Aligner pour que arm_time (idx 15) soit postérieur au Swing High HTF = 200.0 (idx 9 de HTF)
    start_ts = end_ts - (n - 1) * M5_MS
    return [
        make_candle(i, o, h, l, c, step_ms=M5_MS, base_ts=start_ts)
        for (i, o, h, l, c) in base_specs
    ]


def make_btc_swap_instrument() -> OkxSwapInstrument:
    return OkxSwapInstrument.from_okx_dict(
        {
            "instType": "SWAP",
            "instId": "BTC-USDT-SWAP",
            "uly": "BTC-USDT",
            "settleCcy": "USDT",
            "ctVal": "0.01",
            "ctValCcy": "BTC",
            "ctMult": "1",
            "lotSz": "1",
            "minSz": "1",
            "tickSz": "0.1",
            "state": "live",
            "ctType": "linear",
            "maxLmtSz": "10000",
            "maxMktSz": "5000",
            "lever": "100",
        }
    )


# ==============================================================================
# 1. TESTS DES PRIMITIVES ITC / SMC
# ==============================================================================


def test_itc_pivots_structure_alignment_and_zones() -> None:
    spot_htf = build_bullish_htf_series()
    fut_htf = build_bullish_htf_series()

    highs, lows = find_pivots(fut_htf, window=2)
    assert [p.index for p in lows] == [2, 6]
    assert [p.price for p in lows] == [100.0, 110.0]
    assert [p.index for p in highs] == [4, 9]
    assert [p.price for p in highs] == [150.0, 200.0]

    bias, meta = determine_bias(highs, lows)
    assert bias == ItcBias.BULLISH
    assert meta["reason"] == "Higher High + Higher Low"

    alignment = evaluate_directional_alignment(spot_htf, fut_htf)
    assert alignment.is_aligned is True
    assert alignment.aligned_bias == ItcBias.BULLISH
    assert alignment.spot_bias == ItcBias.BULLISH
    assert alignment.futures_bias == ItcBias.BULLISH

    # Désalignement Spot Bullish vs Futures Bearish
    bear_htf = build_bearish_htf_series()
    misaligned = evaluate_directional_alignment(spot_htf, bear_htf)
    assert misaligned.is_aligned is False
    assert misaligned.aligned_bias == ItcBias.NEUTRAL

    # Zones Premium / Discount (midpoint = 150.0)
    disc_zone = calculate_premium_discount(spot_htf, fut_htf, current_price=135.0, bias=ItcBias.BULLISH)
    assert disc_zone.spot_midpoint == 150.0
    assert disc_zone.spot_zone == ItcZone.DISCOUNT
    assert disc_zone.is_discount is True
    assert disc_zone.is_valid is True

    invalid_bull_zone = calculate_premium_discount(spot_htf, fut_htf, current_price=165.0, bias=ItcBias.BULLISH)
    assert invalid_bull_zone.is_valid is False

    prem_zone = calculate_premium_discount(bear_htf, bear_htf, current_price=168.0, bias=ItcBias.BEARISH)
    assert prem_zone.is_premium is True
    assert prem_zone.is_valid is True


def test_itc_sweep_mss_bos_fvg_displacement_ob_and_breaker() -> None:
    htf = build_bullish_htf_series()
    ltf = build_strategy_1_ltf_ready_series(end_ts=htf[-1].time)

    highs, lows = find_pivots(ltf, window=2)
    sweep = find_sweep(ltf, ItcBias.BULLISH, highs, lows)
    assert sweep is not None
    assert sweep.direction == ItcBias.BULLISH
    assert sweep.swept_price == 120.0
    assert sweep.extreme_price == 118.0
    assert sweep.candle_index == 8

    mss = find_mss(ltf, sweep, highs, lows)
    assert mss is not None
    assert mss.direction == ItcBias.BULLISH
    assert mss.pivot_price == 130.0
    assert mss.candle_index == 9

    bos = find_bos(ltf, ItcBias.BULLISH, highs, lows)
    assert bos is not None
    assert bos.pivot_price == 130.0

    fvg = find_fvg(ltf, mss)
    assert fvg is not None
    assert fvg.direction == ItcBias.BULLISH
    assert fvg.lower_price == 123.0
    assert fvg.upper_price == 129.0
    assert fvg.midpoint == 126.0  # Consequent Encroachment (50 %)

    # Vérification Displacement, Order Block et Breaker Block sur la série Strategy 2
    s2_series = build_strategy_2_ltf_series(end_ts=htf[-1].time, mode="ready")
    s2_highs, s2_lows = find_pivots(s2_series, window=2)

    disp = find_displacement(s2_series, candle_index=8)
    assert disp is not None
    assert disp.direction == ItcBias.BEARISH
    assert disp.body_ratio >= 0.6

    bear_ob = find_order_block(s2_series, ItcBias.BEARISH, s2_highs, s2_lows)
    assert bear_ob is not None
    assert bear_ob.source_index == 7
    assert bear_ob.low == 126.0
    assert bear_ob.high == 130.0
    assert bear_ob.status == OrderBlockStatus.INVALIDATED  # Invalidé par la cassure haussière à idx 14

    breaker = find_breaker_block(s2_series, bear_ob, s2_highs, s2_lows)
    assert breaker is not None
    assert breaker.direction == ItcBias.BULLISH
    assert breaker.status == BreakerBlockStatus.ACTIVE
    assert breaker.low == 126.0
    assert breaker.high == 130.0


# ==============================================================================
# 2. TESTS DE PARITÉ STRATEGY_1 ET STRATEGY_2
# ==============================================================================


@pytest.mark.asyncio
async def test_strategy_1_full_progression_and_ready_plan() -> None:
    spot_htf = build_bullish_htf_series()
    fut_htf = build_bullish_htf_series()
    ltf_full = build_strategy_1_ltf_ready_series(end_ts=fut_htf[-1].time)
    engine = StrategyEngine()
    strat1 = get_strategy("strategy_1")

    # 1. Données vides -> NO_BIAS
    empty_sig = await engine.evaluate(
        strategy=strat1,
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=[], futures_htf=[], futures_ltf=[]
        ),
    )
    assert empty_sig.status == SignalStatus.NO_BIAS

    # 2. Avant le sweep (tronqué à idx 8 exclu) -> WAITING_SWEEP
    sig_wait_sweep = await engine.evaluate(
        strategy=strat1,
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=spot_htf, futures_htf=fut_htf, futures_ltf=ltf_full[:8]
        ),
    )
    assert sig_wait_sweep.status == SignalStatus.WAITING_SWEEP

    # 3. Juste après le sweep (idx 8 inclus) -> WAITING_MSS
    sig_wait_mss = await engine.evaluate(
        strategy=strat1,
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=spot_htf, futures_htf=fut_htf, futures_ltf=ltf_full[:9]
        ),
    )
    assert sig_wait_mss.status == SignalStatus.WAITING_MSS
    assert sig_wait_mss.sweep is not None

    # 4. Juste après le MSS sans la 3ème bougie du FVG (idx 9 inclus) -> WAITING_FVG
    sig_wait_fvg = await engine.evaluate(
        strategy=strat1,
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=spot_htf, futures_htf=fut_htf, futures_ltf=ltf_full[:10]
        ),
    )
    assert sig_wait_fvg.status == SignalStatus.WAITING_FVG
    assert sig_wait_fvg.mss is not None

    # 5. Série complète (idx 10 inclus) -> READY avec TradePlan exact
    sig_ready = await engine.evaluate(
        strategy=strat1,
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=spot_htf, futures_htf=fut_htf, futures_ltf=ltf_full
        ),
    )
    assert sig_ready.status == SignalStatus.READY
    assert sig_ready.spot_bias == StratBias.BULLISH
    assert sig_ready.futures_bias == StratBias.BULLISH
    assert sig_ready.trade_plan is not None

    tp = sig_ready.trade_plan
    assert tp.side == TradeSide.BUY
    assert tp.entry_price == pytest.approx(126.0)
    # stop_loss = min(sweep.extreme_price=118.0, fvg.lower_price=123.0) = 118.0
    assert tp.stop_loss == pytest.approx(118.0)
    assert tp.risk_per_unit == pytest.approx(8.0)
    # HTF high > 126.0 le plus récent est 200.0 ; rr_target (2R) = 126 + 16 = 142 -> max(200, 142) = 200.0
    assert tp.take_profit == pytest.approx(200.0)
    assert tp.reward_risk_ratio == pytest.approx((200.0 - 126.0) / 8.0)


@pytest.mark.asyncio
async def test_strategy_2_ready_waiting_invalidation_and_expiration() -> None:
    spot_htf = build_bullish_htf_series()
    fut_htf = build_bullish_htf_series()
    engine = StrategyEngine()
    strat2 = get_strategy("strategy_2")

    # 1. Armé mais en attente du retest du midpoint
    ltf_waiting = build_strategy_2_ltf_series(end_ts=fut_htf[-1].time, mode="armed_waiting_retest")
    sig_waiting = await engine.evaluate(
        strategy=strat2,
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=spot_htf, futures_htf=fut_htf, futures_ltf=ltf_waiting
        ),
    )
    assert sig_waiting.status == SignalStatus.WAITING_FVG
    assert "en attente du retest du midpoint" in sig_waiting.reason

    # 2. Retest valide -> SignalStatus.READY
    ltf_ready = build_strategy_2_ltf_series(end_ts=fut_htf[-1].time, mode="ready")
    sig_ready = await engine.evaluate(
        strategy=strat2,
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=spot_htf, futures_htf=fut_htf, futures_ltf=ltf_ready
        ),
    )
    assert sig_ready.status == SignalStatus.READY
    assert sig_ready.trade_plan is not None
    tp = sig_ready.trade_plan
    assert tp.side == TradeSide.BUY
    assert tp.entry_price == pytest.approx(128.75)
    assert tp.stop_loss == pytest.approx(126.0)  # breaker.low
    assert tp.risk_per_unit == pytest.approx(2.75)
    # Plus proche Swing High HTF > 128.75 formé avant arm_time : 150.0 (idx 4)
    assert tp.take_profit == pytest.approx(150.0)
    assert tp.reward_risk_ratio == pytest.approx((150.0 - 128.75) / 2.75)

    # 3a. Invalidation sur même série structure == entry : find_breaker_block marque le Breaker
    #     INVALIDATED -> Strategy_2 retourne WAITING_MSS ("[BTCUSDT] Breaker Block non activé.")
    ltf_inv = build_strategy_2_ltf_series(end_ts=fut_htf[-1].time, mode="invalidated")
    sig_inv = await engine.evaluate(
        strategy=strat2,
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=spot_htf, futures_htf=fut_htf, futures_ltf=ltf_inv
        ),
    )
    assert sig_inv.status == SignalStatus.WAITING_MSS
    assert "Breaker Block non activé" in sig_inv.reason

    # 3b. Invalidation en multi-timeframe (structure_series != entry_series) :
    #     structure_series garde le Breaker ACTIVE, tandis que entry_series clôture sous breaker.low (126.0)
    #     -> Strategy_2 retourne NO_BIAS ("Breaker invalidé par clôture sous 126.0.")
    sig_inv_mtf = await engine.evaluate(
        strategy=strat2,
        payload=StrategyDataPayload.create(
            symbol="BTCUSDT",
            context_spot=spot_htf,
            context_futures=fut_htf,
            liquidity=ltf_waiting,
            structure=ltf_waiting,
            entry=ltf_inv,
        ),
    )
    assert sig_inv_mtf.status == SignalStatus.NO_BIAS
    assert "Breaker invalidé par clôture sous" in sig_inv_mtf.reason

    # 4. Expiration après > 20 bougies sans retest
    ltf_exp = build_strategy_2_ltf_series(end_ts=fut_htf[-1].time, mode="expired")
    sig_exp = await engine.evaluate(
        strategy=strat2,
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=spot_htf, futures_htf=fut_htf, futures_ltf=ltf_exp
        ),
    )
    assert sig_exp.status == SignalStatus.NO_BIAS
    assert "expiré après 20 bougies" in sig_exp.reason


# ==============================================================================
# 3. TESTS DU RISK MANAGER ET D'OKX SIZING ADAPTER
# ==============================================================================


def test_risk_manager_fixed_and_percentage_and_okx_sizing() -> None:
    rm = RiskManager()
    plan = TradePlan(
        side=TradeSide.BUY,
        entry_price=50_000.0,
        stop_loss=49_500.0,
        take_profit=51_500.0,
        risk_per_unit=500.0,
        reward_per_unit=1_500.0,
        reward_risk_ratio=3.0,
    )
    assert rm.validate(trade_plan=plan) is True

    # 1. Risque FIXED = 25 USDT -> qty_by_risk = 25 / 500 = 0.05 BTC
    #    capital_max = 1000 USDT, leverage_max = 5 -> max_notional = 5000 -> max_qty = 0.10 BTC
    #    -> min(0.05, 0.10) = 0.05 BTC
    cfg_fixed = SlotConfig(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=1000.0,
        risk_type=RiskType.FIXED,
        risk_max=25.0,
        leverage_max=5,
    )
    qty_fixed, lev_fixed = rm.calculate_quantity(
        slot_config=cfg_fixed,
        trade_plan=plan,
        account_balance=2000.0,
    )
    assert qty_fixed == pytest.approx(0.05)
    assert lev_fixed == 5

    # 2. Risque PERCENTAGE = 1 % sur balance 2000 = 20 USDT -> qty_by_risk = 20 / 500 = 0.04 BTC
    cfg_pct = SlotConfig(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=1000.0,
        risk_type=RiskType.PERCENTAGE,
        risk_max=1.0,
        leverage_max=5,
    )
    qty_pct, lev_pct = rm.calculate_quantity(
        slot_config=cfg_pct,
        trade_plan=plan,
        account_balance=2000.0,
    )
    assert qty_pct == pytest.approx(0.04)
    assert lev_pct == 5

    # 3. Plafonnement par capital_max : capital_max=100, lev=2 -> max_notional=200 -> max_qty = 0.004 BTC
    cfg_cap = SlotConfig(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=100.0,
        risk_type=RiskType.FIXED,
        risk_max=50.0,
        leverage_max=2,
    )
    qty_cap, lev_cap = rm.calculate_quantity(
        slot_config=cfg_cap,
        trade_plan=plan,
        account_balance=2000.0,
    )
    assert qty_cap == pytest.approx(0.004)
    assert lev_cap == 2

    # 4. Solde nul -> CapitalException(ZERO_BALANCE)
    with pytest.raises(CapitalException) as exc_info:
        rm.calculate_quantity(slot_config=cfg_fixed, trade_plan=plan, account_balance=0.0)
    assert exc_info.value.reason == CapitalFailureReason.ZERO_BALANCE

    # 5. Adaptation exacte OKX SWAP (ctVal=0.01 BTC, lotSz=1, tickSz=0.1)
    inst = make_btc_swap_instrument()
    adapter = OkxRiskSizingAdapter()
    # 0.047 BTC -> arrondi conservateur DOWN à 4 contrats = 0.04 BTC
    plan_unaligned = TradePlan(
        side=TradeSide.BUY,
        entry_price=50_000.07,  # BUY -> DOWN -> 50000.0
        stop_loss=49_500.03,    # BUY -> UP   -> 49500.1 (distance SL réduite, jamais dégradée)
        take_profit=51_500.09,  # BUY -> DOWN -> 51500.0
        risk_per_unit=500.04,
        reward_per_unit=1_500.02,
        reward_risk_ratio=1_500.02 / 500.04,
    )
    sized = adapter.adapt_risk_manager_output(
        risk_manager_quantity=0.047,
        applied_leverage=5,
        trade_plan=plan_unaligned,
        instrument=inst,
    )
    assert sized.contracts == Decimal("4")
    assert sized.contracts_str == "4"
    assert sized.effective_base_quantity == Decimal("0.04")
    assert sized.normalized_entry_price == Decimal("50000.0")
    assert sized.normalized_stop_loss == Decimal("49500.1")
    assert sized.normalized_take_profit == Decimal("51500.0")
    assert sized.effective_monetary_risk <= sized.planned_monetary_risk
    assert sized.cl_ord_id.isalnum() and len(sized.cl_ord_id) <= 32

    # Rejet strict des floats dans l'interface Decimal directe size_order
    with pytest.raises(OkxSizingFloatError):
        adapter.size_order(
            instrument=inst,
            side=TradeSide.BUY,
            authorized_base_quantity=0.05,  # type: ignore[arg-type]
            entry_price=Decimal("50000"),
            stop_loss=Decimal("49500"),
            take_profit=Decimal("51500"),
            requested_leverage=5,
        )

    # Rejet quantité inférieure à minSz (0.005 BTC < 1 contrat de 0.01 BTC)
    with pytest.raises(OkxMinSizeError):
        adapter.adapt_risk_manager_output(
            risk_manager_quantity=0.005,
            applied_leverage=5,
            trade_plan=plan,
            instrument=inst,
        )

    # Rejet levier supérieur à instrument.lever (150 > 100)
    with pytest.raises(OkxLeverageExceededError):
        adapter.adapt_risk_manager_output(
            risk_manager_quantity=0.05,
            applied_leverage=150,
            trade_plan=plan,
            instrument=inst,
        )


# ==============================================================================
# 4. TESTS DU PAPER TRADING ENGINE + SQLITE WAL (ISOLÉ D'OKX DEMO)
# ==============================================================================


@pytest.mark.asyncio
async def test_paper_engine_lifecycle_fees_pnl_and_sqlite_recovery(tmp_path: Path) -> None:
    db_file = tmp_path / "paper_test.db"
    init_bal = VirtualBalance(account_id="paper-main", initial_balance=Decimal("1000"))
    repo = SqlitePaperRepository(balance=init_bal, sqlite_path=str(db_file))
    await repo.initialize()

    engine = PaperExecutionEngine(repository=repo)
    plan_tp = TradePlan(
        side=TradeSide.BUY,
        entry_price=100.0,
        stop_loss=95.0,
        take_profit=115.0,
        risk_per_unit=5.0,
        reward_per_unit=15.0,
        reward_risk_ratio=3.0,
    )

    # 1. Soumission idempotente d'un même signal -> 1 seul ordre PENDING créé
    ord1 = await engine.submit_signal(
        slot_id="paper-01",
        symbol="BTCUSDT",
        strategy="Strategy_1",
        trade_plan=plan_tp,
        quantity=Decimal("2"),
        leverage=5,
        source_candle_time=1_000,
    )
    ord1_dup = await engine.submit_signal(
        slot_id="paper-01",
        symbol="BTCUSDT",
        strategy="Strategy_1",
        trade_plan=plan_tp,
        quantity=Decimal("2"),
        leverage=5,
        source_candle_time=1_000,
    )
    assert ord1.id == ord1_dup.id
    assert ord1.status == VirtualOrderStatus.PENDING
    assert ord1.reserved_margin == Decimal("40")  # (100 * 2) / 5

    # 2. Bougie qui ne touche pas 100.0 -> reste PENDING
    c_miss = Candle(time=2_000, open=103.0, high=105.0, low=101.0, close=104.0, volume=10.0)
    await engine.process_candle(c_miss, symbol="BTCUSDT")
    assert len(repo.pending_orders("BTCUSDT")) == 1
    assert len(repo.open_positions("BTCUSDT")) == 0

    # 3. Bougie qui touche l'entrée 100.0 -> FILLED, position OPEN (ne sort pas sur la même bougie)
    c_fill = Candle(time=3_000, open=102.0, high=116.0, low=99.5, close=105.0, volume=10.0)
    await engine.process_candle(c_fill, symbol="BTCUSDT")
    assert len(repo.pending_orders("BTCUSDT")) == 0
    open_pos = repo.open_positions("BTCUSDT")
    assert len(open_pos) == 1
    expected_entry_fee = fee(price=Decimal("100"), quantity=Decimal("2"), rate=PAPER_ENTRY_FEE_RATE)
    assert open_pos[0].entry_fee == expected_entry_fee
    assert engine.get_balance().reserved_margin == Decimal("40")

    # 4. Bougie suivante touchant le TP (115.0) sans toucher le SL (95.0) -> CLOSED TAKE_PROFIT
    c_tp = Candle(time=4_000, open=105.0, high=116.0, low=104.0, close=114.0, volume=10.0)
    closed_slots = await engine.process_candle(c_tp, symbol="BTCUSDT")
    assert closed_slots == ["paper-01"]
    assert len(repo.open_positions("BTCUSDT")) == 0

    expected_exit_fee = fee(price=Decimal("115"), quantity=Decimal("2"), rate=PAPER_EXIT_FEE_RATE)
    expected_gross = Decimal("30")  # (115 - 100) * 2
    expected_total_fees = expected_entry_fee + expected_exit_fee
    expected_net = expected_gross - expected_total_fees

    bal = engine.get_balance()
    assert bal.reserved_margin == Decimal("0")
    assert bal.realized_pnl == expected_gross
    assert bal.fees == expected_total_fees
    assert bal.equity == Decimal("1000") + expected_net

    # 5. Test de la règle conservatrice : SL et TP tous deux touchés sur la même bougie -> STOP_LOSS prioritaire
    plan_ambig = TradePlan(
        side=TradeSide.BUY,
        entry_price=200.0,
        stop_loss=190.0,
        take_profit=220.0,
        risk_per_unit=10.0,
        reward_per_unit=20.0,
        reward_risk_ratio=2.0,
    )
    await engine.submit_signal(
        slot_id="paper-02",
        symbol="ETHUSDT",
        strategy="Strategy_2",
        trade_plan=plan_ambig,
        quantity=Decimal("1"),
        leverage=4,
        source_candle_time=5_000,
    )
    await engine.process_candle(
        Candle(time=6_000, open=202.0, high=203.0, low=199.0, close=201.0, volume=10.0),
        symbol="ETHUSDT",
    )
    await engine.process_candle(
        Candle(time=7_000, open=201.0, high=225.0, low=188.0, close=210.0, volume=10.0),
        symbol="ETHUSDT",
    )
    closed_eth = repo.closed_positions(slot_id="paper-02")
    assert len(closed_eth) == 1
    assert closed_eth[0].status == VirtualPositionStatus.CLOSED
    assert closed_eth[0].exit_reason == ExitReason.STOP_LOSS
    assert closed_eth[0].exit_price == Decimal("190")

    journal = await repo.query_trade_journal()
    assert len(journal) == 2
    await repo.close()

    # 6. Restauration après redémarrage complet sur le fichier SQLite WAL
    repo_restarted = SqlitePaperRepository(
        balance=VirtualBalance(account_id="paper-main", initial_balance=Decimal("1000")),
        sqlite_path=str(db_file),
    )
    await repo_restarted.initialize()
    restored_bal = repo_restarted.balance()
    assert restored_bal.realized_pnl == bal.realized_pnl
    assert restored_bal.fees == bal.fees
    assert restored_bal.equity == bal.equity
    assert repo_restarted.count_executed_trades_for_slot("paper-01") == 1
    assert repo_restarted.count_executed_trades_for_slot("paper-02") == 1
    await repo_restarted.close()


# ==============================================================================
# 5. TESTS DES VERROUS DE SÉCURITÉ ANTI-LIVE (ZÉRO OPÉRATION LIVE POSSIBLE)
# ==============================================================================


@dataclass
class _DummyTradeRepo:
    async def count_executed_trades_for_slot(self, *, slot: Slot) -> int:
        return 0


@pytest.mark.asyncio
async def test_all_anti_live_security_locks_enforced() -> None:
    # Verrou Gateway REST OKX : refuse demo=False, simulated_trading=False ou environment=LIVE
    with pytest.raises((OkxLiveModeForbiddenError, OkxDemoConfigError)):
        OkxFuturesGateway(
            api_key="dummy",
            api_secret="dummy",
            passphrase="dummy",
            demo=False,
            environment=TradingEnvironment.DEMO,
            simulated_trading=True,
        )

    with pytest.raises((OkxLiveModeForbiddenError, OkxDemoConfigError)):
        OkxFuturesGateway(
            api_key="dummy",
            api_secret="dummy",
            passphrase="dummy",
            demo=True,
            environment=TradingEnvironment.LIVE,
            simulated_trading=True,
        )

    with pytest.raises((OkxLiveModeForbiddenError, OkxDemoConfigError)):
        OkxFuturesGateway(
            api_key="dummy",
            api_secret="dummy",
            passphrase="dummy",
            demo=True,
            environment=TradingEnvironment.DEMO,
            simulated_trading=False,
        )

    # Verrou WebSocket Privé OKX : refuse l'hôte LIVE ws.okx.com et refuse environment=LIVE
    with pytest.raises(OkxLiveModeForbiddenError):
        OkxPrivateWebSocketClient(
            api_key="dummy",
            api_secret="dummy",
            passphrase="dummy",
            url="wss://ws.okx.com:8443/ws/v5/private",
            demo=True,
            environment=TradingEnvironment.DEMO,
        )

    with pytest.raises((OkxLiveModeForbiddenError, OkxDemoConfigError)):
        OkxPrivateWebSocketClient(
            api_key="dummy",
            api_secret="dummy",
            passphrase="dummy",
            demo=True,
            environment=TradingEnvironment.LIVE,
        )

    # Verrou OrderIdentity / Lifecycle : refuse trading_mode="live"
    with pytest.raises(OkxLifecycleSecurityError):
        OrderIdentity(
            exchange="OKX",
            trading_mode="live",
            inst_id="BTC-USDT-SWAP",
            cl_ord_id="testliveblocked1",
        )

    # Verrou TradeManager & ExecutionEngine : refusent tout slot LIVE et tout slot PAPER
    live_slot = get_slot("live-11")
    paper_slot = get_slot("paper-01")
    tm = TradeManager()
    exec_engine = ExecutionEngine(
        position_manager=PositionManager(),
        risk_manager=RiskManager(),
        trade_manager=tm,
        trade_repository=_DummyTradeRepo(),  # type: ignore[arg-type]
    )

    with pytest.raises(RuntimeError, match="LIVE"):
        tm._require_adapter(live_slot)

    with pytest.raises(RuntimeError, match="PAPER"):
        tm._require_adapter(paper_slot)

    cfg = SlotConfig(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=100.0,
        risk_type=RiskType.FIXED,
        risk_max=5.0,
        leverage_max=3,
    )
    dummy_sig = await strategy_1.evaluate(
        payload=StrategyDataPayload.from_legacy(
            symbol="BTCUSDT", spot_htf=[], futures_htf=[], futures_ltf=[]
        )
    )

    with pytest.raises(RuntimeError, match="LIVE"):
        await exec_engine.execute_signal(
            slot=live_slot,
            slot_config=cfg,
            signal=dummy_sig,
            account_balance=1000.0,
        )

    with pytest.raises(RuntimeError, match="PAPER"):
        await exec_engine.execute_signal(
            slot=paper_slot,
            slot_config=cfg,
            signal=dummy_sig,
            account_balance=1000.0,
        )
