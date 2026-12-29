"""
tests/test_paper_demo_tp_sl_parity.py

Tests comparatifs de parité TP/SL entre Paper Trading (`PaperExecutionEngine`)
et OKX Demo (`TradeManager`) avec entrées strictement identiques :
- `FIXED` BUY/SELL
- Break-Even BUY/SELL
- Trailing Stop SMC BUY/SELL
- Dynamic TP BUY/SELL
- Priorité `STOP_LOSS` sur `TAKE_PROFIT` sur la même bougie
- Règle métier : Dynamic TP activé -> Dynamic SL activé automatiquement
- Immuabilité des timeframes de surveillance figés (Paper et Demo)
- Rétrocompatibilité des anciens snapshots JSON / `NULL`
- Isolation et comptabilité des 3 comptes Paper (`paper:paper-01/02/03`, `paper-main` intact)

Aucune base réelle `data/*.db`, aucun réseau, aucun ordre OKX.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

# Contourne le cycle d'import préexistant en test isolé.
import market.candles  # noqa: F401

from config.capital_profiles import get_profile as get_capital_profile
from config.leverage_profiles import get_profile as get_leverage_profile
from config.mode import TradingMode
from config.risk_profiles import RiskProfile, RiskType
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile as get_tf_profile
from config.trading_mode import TradingEnvironment
from core.models.slot_config import SlotConfig
from execution.exchange_interface import ExchangeConditionalMutationOutcome
from execution.trade_manager import TradeManager
from paper.execution_engine import PaperExecutionEngine
from paper.models import VirtualBalance, VirtualPosition, VirtualPositionStatus
from paper.sqlite_repository import SqlitePaperRepository
from risk_management.tp_sl_policy import (
    TpSlExitReason,
    TpSlMode,
    TpSlPolicyEvaluator,
    TpSlPolicySnapshot,
)
from strategy.models import Bias, Trade, TradeSide, TradeStatus


@dataclass(frozen=True)
class FakeCandle:
    open: float
    high: float
    low: float
    close: float
    volume: float = 100.0
    time: int = 1000


class _FakeDemoAdapter:
    """Adaptateur OKX Demo fictif confirmant instantanément les modifications."""

    def __init__(self) -> None:
        self.sl_calls: list[Decimal] = []
        self.tp_calls: list[Decimal] = []

    async def modify_stop_loss(
        self,
        *,
        symbol: str,
        stop_loss: Decimal,
        side: TradeSide,
        **kwargs,
    ):
        self.sl_calls.append(Decimal(str(stop_loss)))
        return SimpleNamespace(
            succeeded=True,
            normalized_stop_loss=Decimal(str(stop_loss)),
            normalized_take_profit=None,
            s_code="0",
            s_msg="",
            error_message="",
        )

    async def modify_take_profit(
        self,
        *,
        symbol: str,
        take_profit: Decimal,
        side: TradeSide,
        **kwargs,
    ):
        self.tp_calls.append(Decimal(str(take_profit)))
        return SimpleNamespace(
            succeeded=True,
            normalized_stop_loss=None,
            normalized_take_profit=Decimal(str(take_profit)),
            s_code="0",
            s_msg="",
            error_message="",
        )

    async def get_pending_conditional_orders(self, *, symbol: str):
        return []


def _run(coro):
    return asyncio.run(coro)


def _buy_trailing_candles() -> list[FakeCandle]:
    return [
        FakeCandle(100.0, 102.0, 99.0, 101.0, time=2001),
        FakeCandle(101.0, 104.0, 100.5, 103.5, time=2002),
        FakeCandle(103.5, 106.0, 102.0, 105.0, time=2003),
        FakeCandle(105.0, 105.5, 103.0, 104.0, time=2004),
        FakeCandle(104.0, 104.5, 101.5, 102.5, time=2005),
        FakeCandle(102.5, 106.5, 102.0, 106.0, time=2006),
        FakeCandle(106.0, 109.0, 105.0, 108.0, time=2007),
        FakeCandle(108.0, 110.0, 106.5, 109.0, time=2008),
    ]


def _sell_trailing_candles() -> list[FakeCandle]:
    return [
        FakeCandle(100.0, 101.0, 98.0, 99.0, time=2001),
        FakeCandle(99.0, 99.5, 96.0, 96.5, time=2002),
        FakeCandle(96.5, 98.0, 94.0, 95.0, time=2003),
        FakeCandle(95.0, 97.0, 94.5, 96.0, time=2004),
        FakeCandle(96.0, 98.5, 95.5, 97.5, time=2005),
        FakeCandle(97.5, 98.0, 93.5, 94.0, time=2006),
        FakeCandle(94.0, 95.0, 91.0, 92.0, time=2007),
        FakeCandle(92.0, 93.5, 90.0, 91.0, time=2008),
    ]


def _buy_dynamic_tp_candles() -> list[FakeCandle]:
    return [
        FakeCandle(100.0, 105.0, 99.0, 104.0, time=2001),
        FakeCandle(104.0, 110.0, 103.0, 109.0, time=2002),
        FakeCandle(109.0, 118.0, 108.0, 115.0, time=2003),
        FakeCandle(115.0, 116.0, 105.0, 107.0, time=2004),
        FakeCandle(107.0, 109.0, 104.0, 106.0, time=2005),
        FakeCandle(106.0, 109.5, 105.0, 108.0, time=2006),
    ]


def _sell_dynamic_tp_candles() -> list[FakeCandle]:
    return [
        FakeCandle(100.0, 101.0, 95.0, 96.0, time=2001),
        FakeCandle(96.0, 97.0, 90.0, 91.0, time=2002),
        FakeCandle(91.0, 92.0, 82.0, 85.0, time=2003),
        FakeCandle(85.0, 95.0, 84.0, 93.0, time=2004),
        FakeCandle(93.0, 96.0, 91.0, 94.0, time=2005),
        FakeCandle(94.0, 95.0, 90.5, 92.0, time=2006),
    ]


def _make_demo_trade(
    *,
    side: TradeSide,
    entry_price: Decimal,
    stop_loss: Decimal,
    take_profit: Decimal,
    policy: TpSlPolicySnapshot,
    is_be_reached: bool = False,
    last_swing_sl: Decimal | None = None,
) -> Trade:
    return Trade(
        slot=SimpleNamespace(slot_id="demo-01", trading_mode=TradingEnvironment.DEMO),
        symbol="BTCUSDT",
        side=side,
        entry_price=entry_price,
        initial_stop_loss=stop_loss,
        stop_loss=stop_loss,
        take_profit=take_profit,
        initial_take_profit=take_profit,
        quantity=Decimal("1"),
        status=TradeStatus.OPEN,
        created_at=datetime.now(timezone.utc),
        strategy=get_strategy("strategy_1"),
        timeframe_profile=get_tf_profile(1),
        capital_profile=None,  # type: ignore[arg-type]
        risk_profile=None,  # type: ignore[arg-type]
        leverage_profile=None,  # type: ignore[arg-type]
        is_be_reached=is_be_reached,
        last_swing_sl=last_swing_sl,
        tp_sl_policy_json=policy.to_json(),
    )


def _make_paper_engine(tmp_path: Path, slot_id: str = "paper-01", initial: Decimal = Decimal("1000")):
    db_path = tmp_path / f"paper_{slot_id}.db"
    repo = SqlitePaperRepository(
        balance=VirtualBalance(initial_balance=Decimal("10000")),
        sqlite_path=str(db_path),
    )
    _run(repo.configure_slot_balance_async(slot_id=slot_id, initial_balance=initial))
    engine = PaperExecutionEngine(repository=repo, entry_fee_rate=Decimal("0.001"), exit_fee_rate=Decimal("0.001"))
    return repo, engine


def _add_paper_position(
    repo: SqlitePaperRepository,
    *,
    slot_id: str = "paper-01",
    pos_id: str = "pos-1",
    symbol: str = "BTCUSDT",
    side: TradeSide,
    entry_price: Decimal,
    stop_loss: Decimal,
    take_profit: Decimal,
    policy: TpSlPolicySnapshot | None,
    is_be_reached: bool = False,
    last_swing_sl: Decimal | None = None,
    quantity: Decimal = Decimal("1"),
    opening_candle_time: int = 1000,
) -> VirtualPosition:
    pos = VirtualPosition(
        trade_id=pos_id,
        order_id=pos_id,
        slot_id=slot_id,
        symbol=symbol,
        side=side,
        entry_price=entry_price,
        quantity=quantity,
        leverage=Decimal("1"),
        margin=entry_price * quantity,
        initial_stop_loss=stop_loss,
        stop_loss=stop_loss,
        take_profit=take_profit,
        initial_take_profit=take_profit,
        entry_fee=entry_price * quantity * Decimal("0.001"),
        fees=entry_price * quantity * Decimal("0.001"),
        opening_candle_time=opening_candle_time,
        is_be_reached=is_be_reached,
        last_swing_sl=last_swing_sl,
        tp_sl_policy_json=policy.to_json() if policy is not None else None,
        strategy=get_strategy("strategy_1").code,
        exchange="okx",
        market_type="FUTURES",
        risk_reward=Decimal("2"),
    )
    repo.add_position(pos)
    return pos


def _find_paper_position(repo: SqlitePaperRepository, pos_id: str) -> VirtualPosition:
    for p in list(repo.open_positions()) + list(repo.closed_positions()):
        if p.id == pos_id:
            return p
    raise AssertionError(f"Position Paper introuvable : {pos_id}")


def _assert_parity(
    tmp_path: Path,
    *,
    side: TradeSide,
    entry_price: Decimal,
    stop_loss: Decimal,
    take_profit: Decimal,
    candles: list[FakeCandle],
    policy: TpSlPolicySnapshot,
    is_be_reached: bool = False,
    last_swing_sl: Decimal | None = None,
    timeframe: str | None = None,
):
    """Exécute Paper et Demo sur exactement les mêmes entrées et compare chaque champ de décision."""
    expected = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=side,
        entry_price=entry_price,
        current_stop_loss=stop_loss,
        current_take_profit=take_profit,
        candles=candles,
        initial_stop_loss=stop_loss,
        is_be_reached=is_be_reached,
        last_swing_sl=last_swing_sl,
        timeframe=timeframe,
    )

    # OKX Demo
    adapter = _FakeDemoAdapter()
    tm = TradeManager(exchange_adapter=adapter)
    demo_trade = _make_demo_trade(
        side=side,
        entry_price=entry_price,
        stop_loss=stop_loss,
        take_profit=take_profit,
        policy=policy,
        is_be_reached=is_be_reached,
        last_swing_sl=last_swing_sl,
    )
    demo_closed = _run(tm.manage(trade=demo_trade, candles=candles, timeframe=timeframe))

    # Paper Trading
    paper_repo, paper_engine = _make_paper_engine(tmp_path)
    paper_pos = _add_paper_position(
        paper_repo,
        side=side,
        entry_price=entry_price,
        stop_loss=stop_loss,
        take_profit=take_profit,
        policy=policy,
        is_be_reached=is_be_reached,
        last_swing_sl=last_swing_sl,
    )
    closed_slots = _run(
        paper_engine.process_candle(
            candles[-1],
            symbol="BTCUSDT",
            history_candles=candles,
            timeframe=timeframe,
        )
    )
    paper_closed = "paper-01" in closed_slots
    refreshed_pos = _find_paper_position(paper_repo, paper_pos.id)

    assert demo_closed == expected.should_close == paper_closed
    if expected.should_close:
        assert demo_trade.exit_reason == expected.exit_reason.value
        assert demo_trade.exit_price == expected.exit_price
        assert refreshed_pos.exit_reason.value == expected.exit_reason.value
        assert refreshed_pos.exit_price == expected.exit_price
    else:
        assert demo_trade.stop_loss == refreshed_pos.stop_loss
        assert demo_trade.take_profit == refreshed_pos.take_profit
        assert bool(demo_trade.is_be_reached) == bool(refreshed_pos.is_be_reached) == expected.is_be_reached
        assert demo_trade.last_swing_sl == refreshed_pos.last_swing_sl == expected.last_swing_sl
        if expected.new_stop_loss is not None:
            assert demo_trade.stop_loss == expected.new_stop_loss
        if expected.new_take_profit is not None:
            assert demo_trade.take_profit == expected.new_take_profit

    return expected, demo_trade, refreshed_pos


# 1. FIXED BUY / SELL
@pytest.mark.parametrize("side,sl,tp,candles", [
    (TradeSide.BUY, Decimal("95"), Decimal("120"), _buy_dynamic_tp_candles()),
    (TradeSide.SELL, Decimal("105"), Decimal("80"), _sell_dynamic_tp_candles()),
])
def test_parity_fixed_buy_sell(tmp_path: Path, side: TradeSide, sl: Decimal, tp: Decimal, candles: list[FakeCandle]):
    decision, demo, paper = _assert_parity(
        tmp_path,
        side=side,
        entry_price=Decimal("100"),
        stop_loss=sl,
        take_profit=tp,
        candles=candles,
        policy=TpSlPolicySnapshot.fixed(),
    )
    assert not decision.should_close
    assert demo.stop_loss == paper.stop_loss == sl
    assert demo.take_profit == paper.take_profit == tp


# 2. Break-Even BUY / SELL
@pytest.mark.parametrize("side,sl,tp,candle", [
    (TradeSide.BUY, Decimal("95"), Decimal("115"), FakeCandle(100.0, 106.0, 100.0, 105.0, time=2001)),
    (TradeSide.SELL, Decimal("105"), Decimal("85"), FakeCandle(100.0, 100.0, 94.0, 95.0, time=2001)),
])
def test_parity_break_even_buy_sell(tmp_path: Path, side: TradeSide, sl: Decimal, tp: Decimal, candle: FakeCandle):
    policy = TpSlPolicySnapshot.dynamic(enable_break_even=True, enable_trailing_stop=False, enable_dynamic_tp=False)
    decision, demo, paper = _assert_parity(
        tmp_path,
        side=side,
        entry_price=Decimal("100"),
        stop_loss=sl,
        take_profit=tp,
        candles=[candle],
        policy=policy,
    )
    assert decision.break_even_triggered is True
    assert demo.stop_loss == paper.stop_loss == Decimal("100")
    assert demo.is_be_reached is True and paper.is_be_reached is True


# 3. Trailing SMC BUY / SELL
@pytest.mark.parametrize("side,sl,tp,candles", [
    (TradeSide.BUY, Decimal("100"), Decimal("130"), _buy_trailing_candles()),
    (TradeSide.SELL, Decimal("100"), Decimal("70"), _sell_trailing_candles()),
])
def test_parity_trailing_smc_buy_sell(tmp_path: Path, side: TradeSide, sl: Decimal, tp: Decimal, candles: list[FakeCandle]):
    policy = TpSlPolicySnapshot.dynamic(enable_break_even=True, enable_trailing_stop=True, enable_dynamic_tp=False)
    decision, demo, paper = _assert_parity(
        tmp_path,
        side=side,
        entry_price=Decimal("100"),
        stop_loss=sl,
        take_profit=tp,
        candles=candles,
        policy=policy,
        is_be_reached=True,
    )
    assert decision.trailing_triggered is True
    assert demo.stop_loss == paper.stop_loss == decision.new_stop_loss
    assert demo.last_swing_sl == paper.last_swing_sl == decision.last_swing_sl


# 4. Dynamic TP BUY / SELL
@pytest.mark.parametrize("side,sl,tp,candles", [
    (TradeSide.BUY, Decimal("100"), Decimal("110"), _buy_dynamic_tp_candles()),
    (TradeSide.SELL, Decimal("100"), Decimal("90"), _sell_dynamic_tp_candles()),
])
def test_parity_dynamic_tp_buy_sell(tmp_path: Path, side: TradeSide, sl: Decimal, tp: Decimal, candles: list[FakeCandle]):
    policy = TpSlPolicySnapshot.dynamic(enable_break_even=True, enable_trailing_stop=True, enable_dynamic_tp=True)
    decision, demo, paper = _assert_parity(
        tmp_path,
        side=side,
        entry_price=Decimal("100"),
        stop_loss=sl,
        take_profit=tp,
        candles=candles,
        policy=policy,
        is_be_reached=True,
    )
    assert decision.dynamic_tp_triggered is True
    assert demo.take_profit == paper.take_profit == decision.new_take_profit


# 5. Priorité SL sur TP sur la même bougie
@pytest.mark.parametrize("side,sl,tp,candle", [
    (TradeSide.BUY, Decimal("95"), Decimal("110"), FakeCandle(100.0, 115.0, 90.0, 102.0, time=2001)),
    (TradeSide.SELL, Decimal("105"), Decimal("90"), FakeCandle(100.0, 110.0, 85.0, 98.0, time=2001)),
])
def test_parity_sl_priority_over_tp_same_candle(tmp_path: Path, side: TradeSide, sl: Decimal, tp: Decimal, candle: FakeCandle):
    decision, demo, paper = _assert_parity(
        tmp_path,
        side=side,
        entry_price=Decimal("100"),
        stop_loss=sl,
        take_profit=tp,
        candles=[candle],
        policy=TpSlPolicySnapshot.fixed(),
    )
    assert decision.should_close is True
    assert decision.exit_reason == TpSlExitReason.STOP_LOSS
    assert demo.exit_price == paper.exit_price == sl


# 6. Dynamic TP activé -> Dynamic SL activé automatiquement
def test_dynamic_tp_automatically_enables_dynamic_sl():
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=False,
        enable_trailing_stop=False,
        enable_dynamic_tp=True,
    )
    assert policy.mode == TpSlMode.DYNAMIC
    assert policy.enable_dynamic_tp is True
    assert policy.enable_break_even is True
    assert (policy.enable_break_even or policy.enable_trailing_stop) is True

    # D2 préservée : BE + Dynamic TP laisse Trailing Stop désactivé si demandé.
    be_only_dtp = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=False,
        enable_dynamic_tp=True,
    )
    assert be_only_dtp.enable_break_even is True
    assert be_only_dtp.enable_trailing_stop is False
    assert be_only_dtp.enable_dynamic_tp is True

    with pytest.raises(ValueError):
        TpSlPolicySnapshot(mode=TpSlMode.FIXED, enable_dynamic_tp=True)


# 7. Immuabilité et filtrage des timeframes de surveillance (sans bloquer les sorties)
def test_monitor_timeframes_frozen_and_filtered_without_blocking_exits(tmp_path: Path):
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=False,
        enable_dynamic_tp=False,
        stop_loss_monitor_timeframe="15m",
        take_profit_monitor_timeframe="1h",
    )
    # 1) Sur bougie 5m (+1R atteint) : BE ne se déclenche pas car stop_loss_monitor_timeframe == "15m"
    be_candle = FakeCandle(100.0, 106.0, 100.0, 105.0, time=2001)
    dec_5m, demo_5m, paper_5m = _assert_parity(
        tmp_path / "m5",
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        stop_loss=Decimal("95"),
        take_profit=Decimal("115"),
        candles=[be_candle],
        policy=policy,
        timeframe="5m",
    )
    assert dec_5m.break_even_triggered is False
    assert demo_5m.stop_loss == paper_5m.stop_loss == Decimal("95")

    # 2) Sur bougie 15m (+1R atteint) : BE se déclenche sur les deux moteurs
    dec_15m, demo_15m, paper_15m = _assert_parity(
        tmp_path / "m15",
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        stop_loss=Decimal("95"),
        take_profit=Decimal("115"),
        candles=[be_candle],
        policy=policy,
        timeframe="15m",
    )
    assert dec_15m.break_even_triggered is True
    assert demo_15m.stop_loss == paper_15m.stop_loss == Decimal("100")

    # 3) Sortie SL sur bougie 5m : JAMAIS bloquée même si stop_loss_monitor_timeframe == "15m"
    sl_candle = FakeCandle(100.0, 101.0, 94.0, 95.0, time=2002)
    dec_exit, _, _ = _assert_parity(
        tmp_path / "exit",
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        stop_loss=Decimal("95"),
        take_profit=Decimal("115"),
        candles=[sl_candle],
        policy=policy,
        timeframe="5m",
    )
    assert dec_exit.should_close is True
    assert dec_exit.exit_reason == TpSlExitReason.STOP_LOSS


def test_slot_config_to_snapshot_freezes_monitor_timeframes():
    cfg = SlotConfig(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_tf_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=1000.0,
        risk_type=RiskType.PERCENTAGE,
        risk_max=1.0,
        leverage_max=2,
        tp_sl_mode="DYNAMIC",
        break_even_enabled=True,
        trailing_stop_enabled=True,
        dynamic_stop_loss_enabled=True,
        dynamic_take_profit_enabled=False,
        stop_loss_monitor_timeframe="15m",
        take_profit_monitor_timeframe="1h",
    )
    snap = cfg.to_tp_sl_policy_snapshot()
    assert snap.stop_loss_monitor_timeframe == "15m"
    assert snap.take_profit_monitor_timeframe == "1h"

    roundtrip = TpSlPolicySnapshot.from_json(snap.to_json())
    assert roundtrip == snap


# 8. Rétrocompatibilité des anciens snapshots
def test_legacy_snapshots_backward_compatibility():
    assert TpSlPolicySnapshot.from_json(None) == TpSlPolicySnapshot.fixed()
    assert TpSlPolicySnapshot.from_json("") == TpSlPolicySnapshot.fixed()

    legacy_json = json.dumps({
        "schema_version": 1,
        "mode": "DYNAMIC",
        "enable_break_even": True,
        "enable_trailing_stop": False,
        "enable_dynamic_tp": False,
        "break_even_r_multiple": "1",
        "trailing_pivot_window": 2,
        "low_volatility_threshold": "0.8",
        "low_volatility_move_ratio": "0.005",
    })
    snap = TpSlPolicySnapshot.from_json(legacy_json)
    assert snap.mode == TpSlMode.DYNAMIC
    assert snap.stop_loss_monitor_timeframe is None
    assert snap.take_profit_monitor_timeframe is None


# 9. Isolation et comptabilité des 3 comptes Paper (paper-main intact)
def test_three_paper_accounts_isolation_and_accounting(tmp_path: Path):
    db_path = tmp_path / "paper_isolation.db"
    repo = SqlitePaperRepository(
        balance=VirtualBalance(initial_balance=Decimal("10000")),
        sqlite_path=str(db_path),
    )
    _run(repo.configure_slot_balance_async(slot_id="paper-01", initial_balance=Decimal("1000")))
    _run(repo.configure_slot_balance_async(slot_id="paper-02", initial_balance=Decimal("2000")))
    _run(repo.configure_slot_balance_async(slot_id="paper-03", initial_balance=Decimal("3000")))
    engine = PaperExecutionEngine(
        repository=repo,
        entry_fee_rate=Decimal("0.001"),
        exit_fee_rate=Decimal("0.001"),
    )

    main_before = repo.balance("paper-main").equity

    # Position ouverte uniquement sur paper-01
    p1 = _add_paper_position(
        repo,
        slot_id="paper-01",
        pos_id="pos-p1",
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        stop_loss=Decimal("95"),
        take_profit=Decimal("110"),
        policy=TpSlPolicySnapshot.fixed(),
        quantity=Decimal("2"),
    )
    b1 = repo.balance("paper-01")
    b1.reserved_margin += p1.margin
    b1.fees += p1.entry_fee
    b1.recalculate()

    tp_candle = FakeCandle(100.0, 111.0, 99.0, 109.0, time=2001)
    closed = _run(engine.process_candle(tp_candle, symbol="BTCUSDT", slot_ids={"paper-01"}))
    assert closed == ["paper-01"]

    pos_p1 = _find_paper_position(repo, p1.id)
    assert pos_p1.status == VirtualPositionStatus.CLOSED
    # Gross = (110 - 100) * 2 = 20; entry_fee = 0.2; exit_fee = 0.22; net = 19.58
    assert pos_p1.realized_pnl == Decimal("19.58")

    assert repo.balance("paper-02").equity == Decimal("2000")
    assert repo.balance("paper-03").equity == Decimal("3000")
    assert repo.balance("paper-main").equity == main_before
