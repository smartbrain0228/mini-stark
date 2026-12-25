"""
tests/test_trade_manager_tp_sl.py

Tests unitaires pour l'intégration de `TpSlPolicyEvaluator` dans `TradeManager` (Étape 2).
Tous les appels OKX Demo sont mockés : aucun ordre réseau, réel ou Demo.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.trading_mode import TradingEnvironment
from execution.exchange_interface import ExchangeConditionalMutationOutcome
from execution.trade_manager import TradeManager
from strategy.models import Trade, TradeSide, TradeStatus


@dataclass(frozen=True)
class FakeCandle:
    open: float
    high: float
    low: float
    close: float
    volume: float = 100.0
    time: int = 0


def _make_trade(
    *,
    side: TradeSide = TradeSide.BUY,
    entry: str = "100",
    sl: str = "95",
    tp: str = "115",
    is_be_reached: bool = False,
    last_swing_sl: Decimal | None = None,
) -> Trade:
    slot = SimpleNamespace(slot_id="demo-slot-1", trading_mode=TradingEnvironment.DEMO)
    return Trade(
        slot=slot,
        symbol="BTCUSDT",
        side=side,
        entry_price=Decimal(entry),
        initial_stop_loss=Decimal(sl),
        stop_loss=Decimal(sl),
        take_profit=Decimal(tp),
        quantity=Decimal("1"),
        status=TradeStatus.OPEN,
        created_at=datetime.now(timezone.utc),
        strategy="strategy_1",  # type: ignore[arg-type]
        timeframe_profile=None,  # type: ignore[arg-type]
        capital_profile=None,  # type: ignore[arg-type]
        risk_profile=None,  # type: ignore[arg-type]
        leverage_profile=None,  # type: ignore[arg-type]
        is_be_reached=is_be_reached,
        last_swing_sl=last_swing_sl,
    )


def _make_config(*, dyn_sl: bool = False, dyn_tp: bool = False) -> SimpleNamespace:
    return SimpleNamespace(
        dynamic_stop_loss_enabled=dyn_sl,
        dynamic_take_profit_enabled=dyn_tp,
    )


def _make_adapter(
    *,
    sl_succeeded: bool = True,
    tp_succeeded: bool = True,
    sl_error: Exception | None = None,
    tp_error: Exception | None = None,
) -> SimpleNamespace:
    async def modify_stop_loss(*, symbol, stop_loss, side):
        if sl_error is not None:
            raise sl_error
        return ExchangeConditionalMutationOutcome(
            succeeded=sl_succeeded,
            inst_id=f"{symbol}-SWAP",
            algo_id="algo-sl-1",
            algo_cl_ord_id="cl-sl-1",
            normalized_stop_loss=stop_loss,
            s_code=("0" if sl_succeeded else "51000"),
            s_msg=("ok" if sl_succeeded else "rejected"),
            error_message=(None if sl_succeeded else "OKX rejected SL"),
        )

    async def modify_take_profit(*, symbol, take_profit, side):
        if tp_error is not None:
            raise tp_error
        return ExchangeConditionalMutationOutcome(
            succeeded=tp_succeeded,
            inst_id=f"{symbol}-SWAP",
            algo_id="algo-tp-1",
            algo_cl_ord_id="cl-tp-1",
            normalized_take_profit=take_profit,
            s_code=("0" if tp_succeeded else "51000"),
            s_msg=("ok" if tp_succeeded else "rejected"),
            error_message=(None if tp_succeeded else "OKX rejected TP"),
        )

    return SimpleNamespace(
        modify_stop_loss=AsyncMock(side_effect=modify_stop_loss),
        modify_take_profit=AsyncMock(side_effect=modify_take_profit),
    )


def _make_orchestrator() -> SimpleNamespace:
    return SimpleNamespace(
        on_break_even_confirmed=AsyncMock(),
        on_trailing_stop_confirmed=AsyncMock(),
        on_dynamic_tp_confirmed=AsyncMock(),
        on_exchange_error=AsyncMock(),
    )


def _buy_trailing_candles() -> list[FakeCandle]:
    return [
        FakeCandle(100.0, 102.0, 99.0, 101.0),
        FakeCandle(101.0, 104.0, 100.5, 103.5),
        FakeCandle(103.5, 106.0, 102.0, 105.0),
        FakeCandle(105.0, 105.5, 103.0, 104.0),
        FakeCandle(104.0, 104.5, 101.5, 102.5),  # pivot low = 101.5 (> 100.0)
        FakeCandle(102.5, 106.5, 102.0, 106.0),
        FakeCandle(106.0, 109.0, 105.0, 108.0),
        FakeCandle(108.0, 110.0, 106.5, 109.0),
    ]


def _buy_dynamic_tp_candles() -> list[FakeCandle]:
    return [
        FakeCandle(100.0, 105.0, 99.0, 104.0),
        FakeCandle(104.0, 110.0, 103.0, 109.0),
        FakeCandle(109.0, 118.0, 108.0, 115.0),  # pivot high = 118.0 (> 110.0)
        FakeCandle(115.0, 116.0, 105.0, 107.0),
        FakeCandle(107.0, 109.0, 104.0, 106.0),
        FakeCandle(106.0, 109.5, 105.0, 108.0),
    ]


# 1. DEMO FIXED BUY : aucun Break-Even
@pytest.mark.asyncio
async def test_demo_fixed_buy_no_break_even() -> None:
    adapter = _make_adapter()
    manager = TradeManager(exchange_adapter=adapter)
    trade = _make_trade(side=TradeSide.BUY, entry="100", sl="95", tp="120")

    closed = await manager.manage(
        trade=trade,
        candles=[FakeCandle(100.0, 106.0, 100.0, 105.0)],  # +1R atteint
        config=_make_config(dyn_sl=False, dyn_tp=False),
    )
    assert closed is False
    assert trade.stop_loss == Decimal("95")
    assert trade.take_profit == Decimal("120")
    assert trade.is_be_reached is False
    adapter.modify_stop_loss.assert_not_called()
    adapter.modify_take_profit.assert_not_called()


# 2. DEMO FIXED SELL : aucun Break-Even
@pytest.mark.asyncio
async def test_demo_fixed_sell_no_break_even() -> None:
    adapter = _make_adapter()
    manager = TradeManager(exchange_adapter=adapter)
    trade = _make_trade(side=TradeSide.SELL, entry="100", sl="105", tp="80")

    closed = await manager.manage(
        trade=trade,
        candles=[FakeCandle(100.0, 100.0, 94.0, 95.0)],  # +1R atteint
        config=_make_config(dyn_sl=False, dyn_tp=False),
    )
    assert closed is False
    assert trade.stop_loss == Decimal("105")
    assert trade.take_profit == Decimal("80")
    assert trade.is_be_reached is False
    adapter.modify_stop_loss.assert_not_called()
    adapter.modify_take_profit.assert_not_called()


# 3. DEMO FIXED : aucun appel de modification SL/TP à +1R / +2R ou sans config
@pytest.mark.asyncio
async def test_demo_fixed_and_missing_config_never_modify_sl_or_tp() -> None:
    adapter = _make_adapter()
    manager = TradeManager(exchange_adapter=adapter)
    trade = _make_trade(side=TradeSide.BUY, entry="100", sl="95", tp="120")

    # +2R avec config FIXED
    await manager.manage(
        trade=trade,
        candles=[FakeCandle(105.0, 111.0, 104.0, 110.0)],
        config=_make_config(dyn_sl=False, dyn_tp=False),
    )
    # Sans config => fallback conservateur FIXED
    await manager.manage(
        trade=trade,
        candles=[FakeCandle(105.0, 111.0, 104.0, 110.0)],
        config=None,
    )
    assert trade.stop_loss == Decimal("95")
    assert trade.take_profit == Decimal("120")
    assert trade.is_be_reached is False
    adapter.modify_stop_loss.assert_not_called()
    adapter.modify_take_profit.assert_not_called()


# 4. DEMO DYNAMIC BUY : Break-Even à +1R
@pytest.mark.asyncio
async def test_demo_dynamic_buy_break_even_at_plus_1r() -> None:
    adapter = _make_adapter()
    orch = _make_orchestrator()
    manager = TradeManager(exchange_adapter=adapter)
    manager.set_orchestrator(orch)
    trade = _make_trade(side=TradeSide.BUY, entry="100", sl="95", tp="120")

    closed = await manager.manage(
        trade=trade,
        candles=[FakeCandle(100.0, 106.0, 100.0, 105.0)],
        config=_make_config(dyn_sl=True, dyn_tp=False),
    )
    assert closed is False
    assert trade.stop_loss == Decimal("100")
    assert trade.is_be_reached is True
    adapter.modify_stop_loss.assert_awaited_once_with(
        symbol="BTCUSDT", stop_loss=Decimal("100"), side=TradeSide.BUY
    )
    adapter.modify_take_profit.assert_not_called()
    orch.on_break_even_confirmed.assert_awaited_once()


# 5. DEMO DYNAMIC SELL : Break-Even à +1R
@pytest.mark.asyncio
async def test_demo_dynamic_sell_break_even_at_plus_1r() -> None:
    adapter = _make_adapter()
    orch = _make_orchestrator()
    manager = TradeManager(exchange_adapter=adapter)
    manager.set_orchestrator(orch)
    trade = _make_trade(side=TradeSide.SELL, entry="100", sl="105", tp="80")

    closed = await manager.manage(
        trade=trade,
        candles=[FakeCandle(100.0, 100.0, 94.0, 95.0)],
        config=_make_config(dyn_sl=True, dyn_tp=False),
    )
    assert closed is False
    assert trade.stop_loss == Decimal("100")
    assert trade.is_be_reached is True
    adapter.modify_stop_loss.assert_awaited_once_with(
        symbol="BTCUSDT", stop_loss=Decimal("100"), side=TradeSide.SELL
    )
    orch.on_break_even_confirmed.assert_awaited_once()


# 6. Trailing Stop après Break-Even
@pytest.mark.asyncio
async def test_demo_trailing_stop_after_break_even() -> None:
    adapter = _make_adapter()
    orch = _make_orchestrator()
    manager = TradeManager(exchange_adapter=adapter)
    manager.set_orchestrator(orch)
    trade = _make_trade(
        side=TradeSide.BUY, entry="100", sl="100", tp="120", is_be_reached=True
    )

    closed = await manager.manage(
        trade=trade,
        candles=_buy_trailing_candles(),
        config=_make_config(dyn_sl=True, dyn_tp=False),
    )
    assert closed is False
    assert trade.stop_loss == Decimal("101.5")
    assert trade.last_swing_sl == Decimal("101.5")
    adapter.modify_stop_loss.assert_awaited_once_with(
        symbol="BTCUSDT", stop_loss=Decimal("101.5"), side=TradeSide.BUY
    )
    orch.on_trailing_stop_confirmed.assert_awaited_once()


# 7. Dynamic TP activé
@pytest.mark.asyncio
async def test_demo_dynamic_tp_enabled_updates_take_profit() -> None:
    adapter = _make_adapter()
    orch = _make_orchestrator()
    manager = TradeManager(exchange_adapter=adapter)
    manager.set_orchestrator(orch)
    trade = _make_trade(
        side=TradeSide.BUY, entry="100", sl="95", tp="110", is_be_reached=True
    )

    closed = await manager.manage(
        trade=trade,
        candles=_buy_dynamic_tp_candles(),
        config=_make_config(dyn_sl=True, dyn_tp=True),
    )
    assert closed is False
    assert Decimal("110") < trade.take_profit <= Decimal("118")
    adapter.modify_take_profit.assert_awaited_once()
    orch.on_dynamic_tp_confirmed.assert_awaited_once()


# 8. Dynamic TP désactivé
@pytest.mark.asyncio
async def test_demo_dynamic_tp_disabled_does_not_call_modify_tp() -> None:
    adapter = _make_adapter()
    manager = TradeManager(exchange_adapter=adapter)
    trade = _make_trade(
        side=TradeSide.BUY, entry="100", sl="95", tp="110", is_be_reached=True
    )

    await manager.manage(
        trade=trade,
        candles=_buy_dynamic_tp_candles(),
        config=_make_config(dyn_sl=True, dyn_tp=False),
    )
    assert trade.take_profit == Decimal("110")
    adapter.modify_take_profit.assert_not_called()


# 9. SL et TP touchés simultanément : STOP_LOSS prioritaire
@pytest.mark.asyncio
async def test_demo_same_candle_sl_and_tp_prioritizes_stop_loss() -> None:
    adapter = _make_adapter()
    manager = TradeManager(exchange_adapter=adapter)
    trade = _make_trade(side=TradeSide.BUY, entry="100", sl="95", tp="115")

    closed = await manager.manage(
        trade=trade,
        candles=[FakeCandle(100.0, 120.0, 80.0, 100.0)],
        config=_make_config(dyn_sl=True, dyn_tp=True),
    )
    assert closed is True
    assert trade.status == TradeStatus.CLOSED
    assert trade.exit_reason == "STOP_LOSS"
    assert trade.exit_price == Decimal("95")
    adapter.modify_stop_loss.assert_not_called()
    adapter.modify_take_profit.assert_not_called()


# 10. Refus OKX : aucune mutation locale + notification d'erreur
@pytest.mark.asyncio
async def test_demo_okx_refusal_keeps_local_state_unchanged() -> None:
    adapter = _make_adapter(sl_succeeded=False, tp_succeeded=False)
    orch = _make_orchestrator()
    manager = TradeManager(exchange_adapter=adapter)
    manager.set_orchestrator(orch)
    trade = _make_trade(side=TradeSide.BUY, entry="100", sl="95", tp="110")

    closed = await manager.manage(
        trade=trade,
        candles=[FakeCandle(100.0, 106.0, 100.0, 105.0)],  # déclenche BE
        config=_make_config(dyn_sl=True, dyn_tp=False),
    )
    assert closed is False
    assert trade.stop_loss == Decimal("95")
    assert trade.is_be_reached is False
    assert trade.last_swing_sl is None
    orch.on_break_even_confirmed.assert_not_called()
    orch.on_exchange_error.assert_awaited_once()


# 11. Exception réseau : aucune mutation locale + notification d'erreur + propagation
@pytest.mark.asyncio
async def test_demo_network_exception_keeps_local_state_unchanged() -> None:
    adapter = _make_adapter(sl_error=ConnectionError("OKX timeout"))
    orch = _make_orchestrator()
    manager = TradeManager(exchange_adapter=adapter)
    manager.set_orchestrator(orch)
    trade = _make_trade(side=TradeSide.BUY, entry="100", sl="95", tp="120")

    with pytest.raises(ConnectionError, match="OKX timeout"):
        await manager.manage(
            trade=trade,
            candles=[FakeCandle(100.0, 106.0, 100.0, 105.0)],
            config=_make_config(dyn_sl=True, dyn_tp=False),
        )

    assert trade.stop_loss == Decimal("95")
    assert trade.is_be_reached is False
    orch.on_break_even_confirmed.assert_not_called()
    orch.on_exchange_error.assert_awaited_once()


# 12. Trailing Stop et Dynamic TP ne reculent jamais
@pytest.mark.asyncio
async def test_demo_trailing_and_dynamic_tp_never_move_backward() -> None:
    adapter = _make_adapter()
    manager = TradeManager(exchange_adapter=adapter)
    trade = _make_trade(
        side=TradeSide.BUY,
        entry="100",
        sl="103",
        tp="125",  # > pivot high 118
        is_be_reached=True,
        last_swing_sl=Decimal("103"),
    )

    await manager.manage(
        trade=trade,
        candles=_buy_trailing_candles(),
        config=_make_config(dyn_sl=True, dyn_tp=True),
    )
    assert trade.stop_loss == Decimal("103")
    assert trade.take_profit == Decimal("125")
    adapter.modify_stop_loss.assert_not_called()
    adapter.modify_take_profit.assert_not_called()
