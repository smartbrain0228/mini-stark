"""
tests/test_okx_protection_guarantee.py

Tests hors ligne (mocks OKX stricts) de la garantie de protection réelle côté exchange :
- Vérification post-fill (direct & PENDING -> FILLED).
- Une seule tentative de secours ciblée + revérification obligatoire sur OKX.
- Fermeture d'urgence et alertes critiques si non protégé.
- Réconciliation obligatoire dans TradeManager après timeout/exception réseau.
- Vérification et secours au redémarrage dans resync_open_positions().
- Zéro ordre réel, zéro appel réseau.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.trading_mode import TradingEnvironment
from core.startup import resync_open_positions
from execution.exchange_interface import (
    ExchangeClosePositionResult,
    ExchangeConditionalMutationOutcome,
    ExchangeConditionalOrderSnapshot,
    ExchangeExecutionSummary,
    ExchangeOrderSubmissionResult,
    ExchangePositionSnapshot,
    ExchangeReconciliationOutcome,
)
from execution.execution_engine import ExecutionEngine
from execution.position_manager import PositionManager
from execution.risk_manager import RiskManager
from execution.trade_manager import TradeManager
from strategy.models import Signal, SignalStatus, Trade, TradePlan, TradeSide, TradeStatus


@dataclass(frozen=True)
class FakeCandle:
    open: float
    high: float
    low: float
    close: float
    volume: float = 100.0
    time: int = 0


def _algo(
    *,
    inst_id: str = "BTC-USDT-SWAP",
    side: str = "sell",
    sl: str | None = "95",
    tp: str | None = "115",
    algo_id: str = "algo-1",
    pos_side: str = "net",
) -> ExchangeConditionalOrderSnapshot:
    return ExchangeConditionalOrderSnapshot(
        inst_id=inst_id,
        algo_id=algo_id,
        algo_cl_ord_id=f"cl-{algo_id}",
        ord_type="oco" if (sl and tp) else "conditional",
        side=side,
        pos_side=pos_side,
        td_mode="isolated",
        state="live",
        contracts=Decimal("1"),
        base_quantity=Decimal("1"),
        sl_trigger_px=(Decimal(sl) if sl is not None else None),
        tp_trigger_px=(Decimal(tp) if tp is not None else None),
        reduce_only=True,
    )


def _pos_snap(
    *,
    inst_id: str = "BTC-USDT-SWAP",
    symbol: str = "BTCUSDT",
    net_side: str = "BUY",
    qty: str = "1",
) -> ExchangePositionSnapshot:
    return ExchangePositionSnapshot(
        exchange="OKX",
        environment=TradingEnvironment.DEMO,
        inst_id=inst_id,
        symbol=symbol,
        pos_side="net",
        net_side=net_side,
        mgn_mode="isolated",
        contracts=Decimal(qty),
        base_quantity=Decimal(qty),
        entry_price=Decimal("100"),
        mark_price=Decimal("100"),
        liquidation_price=Decimal("50"),
        leverage=Decimal("2"),
        margin=Decimal("50"),
        unrealized_pnl=Decimal("0"),
    )


def _submission(state: str = "FILLED") -> ExchangeOrderSubmissionResult:
    return ExchangeOrderSubmissionResult(
        succeeded=True,
        submitted=True,
        exchange="OKX",
        trading_mode="demo",
        slot_id="demo-1",
        client_trade_uid="uid-1",
        internal_uid="iuid-1",
        inst_id="BTC-USDT-SWAP",
        ord_id="ord-1",
        cl_ord_id="cl-1",
        attach_algo_cl_ord_id="alg-cl-1",
        side="buy",
        pos_side="net",
        td_mode="isolated",
        ord_type="market",
        requested_contracts=Decimal("1"),
        requested_base_quantity=Decimal("1"),
        executed_contracts=Decimal("1") if state == "FILLED" else Decimal("0"),
        executed_base_quantity=Decimal("1") if state == "FILLED" else Decimal("0"),
        average_fill_price=Decimal("100") if state == "FILLED" else None,
        normalized_entry_price=Decimal("100"),
        normalized_stop_loss=Decimal("95"),
        normalized_take_profit=Decimal("115"),
        applied_leverage=2,
        lifecycle_state=state,
        s_code="0",
        s_msg="ok",
    )


def _make_trade(
    *,
    side: TradeSide = TradeSide.BUY,
    sl: str = "95",
    tp: str = "115",
) -> Trade:
    slot = SimpleNamespace(slot_id="demo-1", trading_mode=TradingEnvironment.DEMO)
    return Trade(
        slot=slot,
        symbol="BTCUSDT",
        side=side,
        entry_price=Decimal("100"),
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
        client_trade_uid="uid-1",
    )


def _make_engine_and_deps(adapter):
    pos_mgr = PositionManager()
    trade_repo = SimpleNamespace(
        create=AsyncMock(),
        update=AsyncMock(),
        count_executed_trades_for_slot=AsyncMock(return_value=0),
    )
    risk = SimpleNamespace(
        validate=lambda trade_plan: True,
        calculate_quantity=lambda slot_config, trade_plan, account_balance: (1.0, 2),
    )
    tm = TradeManager(exchange_adapter=adapter)
    orch = SimpleNamespace(
        on_trade_opened=AsyncMock(),
        on_exchange_error=AsyncMock(),
        on_break_even_confirmed=AsyncMock(),
        on_trailing_stop_confirmed=AsyncMock(),
        on_dynamic_tp_confirmed=AsyncMock(),
    )
    engine = ExecutionEngine(
        position_manager=pos_mgr,
        risk_manager=risk,  # type: ignore[arg-type]
        trade_manager=tm,
        trade_repository=trade_repo,  # type: ignore[arg-type]
        exchange_adapter=adapter,
    )
    engine.set_orchestrator(orch)
    slot = SimpleNamespace(slot_id="demo-1", trading_mode=TradingEnvironment.DEMO)
    slot_config = SimpleNamespace(
        slot_id="demo-1",
        asset_symbol="BTCUSDT",
        strategy="strategy_1",
        strategy_timeframe_profile=None,
        capital_max=1000.0,
        risk_type="PERCENTAGE",
        risk_max=1.0,
        leverage_max=2,
        max_positions=1,
        max_trades=None,
    )
    plan = TradePlan(
        side=TradeSide.BUY,
        entry_price=100.0,
        stop_loss=95.0,
        take_profit=115.0,
        risk_per_unit=5.0,
        reward_per_unit=15.0,
        reward_risk_ratio=3.0,
    )
    sig = SimpleNamespace(status=SignalStatus.READY, trade_plan=plan)
    return engine, pos_mgr, trade_repo, orch, slot, slot_config, sig


def _base_adapter(
    *,
    sub_state: str = "FILLED",
    algos_sequence: list[tuple[ExchangeConditionalOrderSnapshot, ...]] | None = None,
    modify_succeeded: bool = True,
    close_succeeded: bool = True,
):
    seq = list(algos_sequence or [(_algo(),)])
    idx = {"i": 0}

    async def get_algos(symbol=None):
        i = min(idx["i"], len(seq) - 1)
        idx["i"] += 1
        return seq[i]

    return SimpleNamespace(
        place_order=AsyncMock(return_value=_submission(sub_state)),
        has_active_order_for_slot=AsyncMock(return_value=False),
        get_execution_summary=AsyncMock(
            return_value=ExchangeExecutionSummary(
                order_id="ord-1",
                cl_ord_id="cl-1",
                inst_id="BTC-USDT-SWAP",
                confirmed=True,
                avg_price=Decimal("100"),
                fees=Decimal("0.05"),
            )
        ),
        get_pending_conditional_orders=AsyncMock(side_effect=get_algos),
        modify_sl_tp=AsyncMock(
            return_value=ExchangeConditionalMutationOutcome(
                succeeded=modify_succeeded,
                inst_id="BTC-USDT-SWAP",
                algo_id="algo-new",
                algo_cl_ord_id="cl-new",
                s_code=("0" if modify_succeeded else "51000"),
                s_msg=("ok" if modify_succeeded else "rejected"),
                error_message=(None if modify_succeeded else "OKX rejected"),
            )
        ),
        close_position=AsyncMock(
            return_value=ExchangeClosePositionResult(
                succeeded=close_succeeded,
                submitted=True,
                inst_id="BTC-USDT-SWAP",
                ord_id="close-1",
                cl_ord_id="cl-close-1",
                closed_contracts=Decimal("1"),
                closed_base_quantity=Decimal("1"),
                lifecycle_state=("FILLED" if close_succeeded else "REJECTED"),
                s_code=("0" if close_succeeded else "51001"),
                s_msg=("ok" if close_succeeded else "close failed"),
                error_message=(None if close_succeeded else "close failed"),
            )
        ),
        reconcile_order=AsyncMock(
            return_value=ExchangeReconciliationOutcome(
                internal_uid="iuid-1",
                inst_id="BTC-USDT-SWAP",
                ord_id="ord-1",
                cl_ord_id="cl-1",
                found=True,
                source="order",
                lifecycle_state="FILLED",
                executed_contracts=Decimal("1"),
                executed_base_quantity=Decimal("1"),
                average_fill_price=Decimal("100"),
            )
        ),
    )


# 1. FILLED avec SL et TP confirmés
@pytest.mark.asyncio
async def test_filled_with_confirmed_sl_and_tp() -> None:
    adapter = _base_adapter(algos_sequence=[(_algo(sl="95", tp="115"),)])
    engine, pos_mgr, repo, orch, slot, cfg, sig = _make_engine_and_deps(adapter)

    ok = await engine.execute_signal(slot=slot, slot_config=cfg, signal=sig, account_balance=1000.0)
    assert ok is True
    assert pos_mgr.count_for_slot(slot) == 1
    repo.create.assert_awaited_once()
    adapter.modify_sl_tp.assert_not_called()
    adapter.close_position.assert_not_called()
    orch.on_exchange_error.assert_not_called()


# 2. SL absent, secours réussi (+ transition PENDING -> FILLED)
@pytest.mark.asyncio
async def test_missing_sl_recovered_on_pending_to_filled() -> None:
    adapter = _base_adapter(
        sub_state="PENDING",
        algos_sequence=[(_algo(sl=None, tp="115"),), (_algo(sl="95", tp="115"),)],
    )
    engine, pos_mgr, repo, orch, slot, cfg, sig = _make_engine_and_deps(adapter)

    assert await engine.execute_signal(slot=slot, slot_config=cfg, signal=sig, account_balance=1000.0) is False
    res = await engine.reconcile_okx_pending()
    assert res["cl-1"] == "FILLED"
    assert pos_mgr.count_for_slot(slot) == 1
    adapter.modify_sl_tp.assert_awaited_once_with(
        symbol="BTC-USDT-SWAP", stop_loss=Decimal("95"), take_profit=None, side=TradeSide.BUY
    )
    adapter.close_position.assert_not_called()


# 3. TP absent, secours réussi
@pytest.mark.asyncio
async def test_missing_tp_recovered_successfully() -> None:
    adapter = _base_adapter(
        algos_sequence=[(_algo(sl="95", tp=None),), (_algo(sl="95", tp="115"),)],
    )
    engine, pos_mgr, repo, orch, slot, cfg, sig = _make_engine_and_deps(adapter)

    ok = await engine.execute_signal(slot=slot, slot_config=cfg, signal=sig, account_balance=1000.0)
    assert ok is True
    adapter.modify_sl_tp.assert_awaited_once_with(
        symbol="BTC-USDT-SWAP", stop_loss=None, take_profit=Decimal("115"), side=TradeSide.BUY
    )
    adapter.close_position.assert_not_called()


# 4. SL et TP absents, secours réussi
@pytest.mark.asyncio
async def test_missing_both_sl_and_tp_recovered_successfully() -> None:
    adapter = _base_adapter(
        algos_sequence=[(), (_algo(sl="95", tp="115"),)],
    )
    engine, pos_mgr, repo, orch, slot, cfg, sig = _make_engine_and_deps(adapter)

    ok = await engine.execute_signal(slot=slot, slot_config=cfg, signal=sig, account_balance=1000.0)
    assert ok is True
    adapter.modify_sl_tp.assert_awaited_once_with(
        symbol="BTC-USDT-SWAP", stop_loss=Decimal("95"), take_profit=Decimal("115"), side=TradeSide.BUY
    )
    adapter.close_position.assert_not_called()


# 5. Secours refusé par OKX (une seule tentative) + 7. Fermeture d'urgence réussie
@pytest.mark.asyncio
async def test_fallback_rejected_triggers_single_attempt_and_emergency_close() -> None:
    adapter = _base_adapter(algos_sequence=[()], modify_succeeded=False, close_succeeded=True)
    engine, pos_mgr, repo, orch, slot, cfg, sig = _make_engine_and_deps(adapter)

    ok = await engine.execute_signal(slot=slot, slot_config=cfg, signal=sig, account_balance=1000.0)
    assert ok is False
    assert pos_mgr.count_for_slot(slot) == 0
    repo.create.assert_not_called()
    assert adapter.modify_sl_tp.await_count == 1
    adapter.close_position.assert_awaited_once()
    orch.on_exchange_error.assert_awaited_once()


# 6. Secours confirmé mais non visible lors de la revérification -> fermeture d'urgence
@pytest.mark.asyncio
async def test_fallback_confirmed_but_invisible_on_recheck_triggers_emergency_close() -> None:
    adapter = _base_adapter(algos_sequence=[(), ()], modify_succeeded=True, close_succeeded=True)
    engine, pos_mgr, repo, orch, slot, cfg, sig = _make_engine_and_deps(adapter)

    ok = await engine.execute_signal(slot=slot, slot_config=cfg, signal=sig, account_balance=1000.0)
    assert ok is False
    assert pos_mgr.count_for_slot(slot) == 0
    assert adapter.modify_sl_tp.await_count == 1
    adapter.close_position.assert_awaited_once()


# 8. Échec de fermeture d'urgence -> alerte critique + état unprotected conservé
@pytest.mark.asyncio
async def test_emergency_close_failure_emits_critical_alert() -> None:
    adapter = _base_adapter(algos_sequence=[()], modify_succeeded=False, close_succeeded=False)
    engine, pos_mgr, repo, orch, slot, cfg, sig = _make_engine_and_deps(adapter)

    ok = await engine.execute_signal(slot=slot, slot_config=cfg, signal=sig, account_balance=1000.0)
    assert ok is False
    assert "demo-1:BTC-USDT-SWAP:BUY" in engine._unprotected_positions
    assert orch.on_exchange_error.await_count == 2
    last_call = orch.on_exchange_error.await_args_list[-1]
    assert "CRITICAL" in last_call.kwargs["action_type"]


# 9, 10 & 11. Timeout réseau -> réconciliation obligatoire -> reprise ou blocage
@pytest.mark.asyncio
async def test_trade_manager_timeout_forces_reconciliation_before_resume() -> None:
    calls = {"sl": 0}

    async def modify_sl(*, symbol, stop_loss, side):
        calls["sl"] += 1
        if calls["sl"] == 1:
            raise TimeoutError("OKX timeout")
        return ExchangeConditionalMutationOutcome(
            succeeded=True,
            inst_id="BTC-USDT-SWAP",
            algo_id="algo-sl",
            algo_cl_ord_id="cl-sl",
            normalized_stop_loss=stop_loss,
            s_code="0",
            s_msg="ok",
        )

    adapter = SimpleNamespace(
        modify_stop_loss=AsyncMock(side_effect=modify_sl),
        modify_take_profit=AsyncMock(),
        get_pending_conditional_orders=AsyncMock(side_effect=ConnectionError("offline")),
    )
    orch = SimpleNamespace(
        on_exchange_error=AsyncMock(),
        on_break_even_confirmed=AsyncMock(),
        on_trailing_stop_confirmed=AsyncMock(),
        on_dynamic_tp_confirmed=AsyncMock(),
    )
    tm = TradeManager(exchange_adapter=adapter)
    tm.set_orchestrator(orch)
    trade = _make_trade(sl="95", tp="120")
    cfg = SimpleNamespace(dynamic_stop_loss_enabled=True, dynamic_take_profit_enabled=False)

    # 9. Timeout pendant Break-Even -> _needs_reconciliation activé
    with pytest.raises(TimeoutError):
        await tm.manage(trade=trade, candles=[FakeCandle(100, 106, 100, 105)], config=cfg)
    assert tm.needs_reconciliation(trade) is True
    assert trade.stop_loss == Decimal("95")

    # 11. Réconciliation impossible -> gestion dynamique bloquée (zéro nouvel appel modify_stop_loss)
    await tm.manage(trade=trade, candles=[FakeCandle(100, 106, 100, 105)], config=cfg)
    assert tm.needs_reconciliation(trade) is True
    assert adapter.modify_stop_loss.await_count == 1

    # 10. Réconciliation réussie -> état aligné sur OKX et reprise autorisée
    adapter.get_pending_conditional_orders = AsyncMock(return_value=(_algo(sl="96", tp="120"),))
    await tm.manage(trade=trade, candles=[FakeCandle(100, 106, 100, 105)], config=cfg)
    assert tm.needs_reconciliation(trade) is False
    assert trade.stop_loss == Decimal("100")  # réconcilié à 96 puis BE confirmé à 100
    assert adapter.modify_stop_loss.await_count == 2


# 12. Redémarrage avec protection complète
@pytest.mark.asyncio
async def test_startup_resync_with_complete_protection() -> None:
    trade = _make_trade(sl="95", tp="115")
    trade_repo = SimpleNamespace(open_trades=AsyncMock(return_value=[trade]), update=AsyncMock())
    pos_mgr = PositionManager()
    adapter = SimpleNamespace(
        reconcile_pending_orders=AsyncMock(return_value=()),
        get_open_positions=AsyncMock(return_value=(_pos_snap(),)),
        get_pending_conditional_orders=AsyncMock(return_value=(_algo(sl="96", tp="116"),)),
        modify_sl_tp=AsyncMock(),
        close_position=AsyncMock(),
    )
    count = await resync_open_positions(
        trade_repository=trade_repo, position_manager=pos_mgr, exchange_adapter=adapter
    )
    assert count == 1
    assert trade.stop_loss == Decimal("96")
    assert trade.take_profit == Decimal("116")
    adapter.modify_sl_tp.assert_not_called()
    adapter.close_position.assert_not_called()


# 13. Redémarrage avec protection incomplète -> secours + échec -> alerte & fermeture d'urgence
@pytest.mark.asyncio
async def test_startup_resync_incomplete_protection_triggers_fallback_and_emergency_close() -> None:
    trade = _make_trade(sl="95", tp="115")
    trade_repo = SimpleNamespace(open_trades=AsyncMock(return_value=[trade]), update=AsyncMock())
    pos_mgr = PositionManager()
    orch = SimpleNamespace(on_exchange_error=AsyncMock())
    adapter = SimpleNamespace(
        reconcile_pending_orders=AsyncMock(return_value=()),
        get_open_positions=AsyncMock(return_value=(_pos_snap(),)),
        get_pending_conditional_orders=AsyncMock(return_value=()),
        modify_sl_tp=AsyncMock(
            return_value=ExchangeConditionalMutationOutcome(
                succeeded=False,
                inst_id="BTC-USDT-SWAP",
                algo_id="",
                algo_cl_ord_id="",
                s_code="51000",
                s_msg="rejected",
                error_message="rejected",
            )
        ),
        close_position=AsyncMock(
            return_value=ExchangeClosePositionResult(
                succeeded=True,
                submitted=True,
                inst_id="BTC-USDT-SWAP",
                ord_id="close-1",
                cl_ord_id="cl-close-1",
                closed_contracts=Decimal("1"),
                closed_base_quantity=Decimal("1"),
                lifecycle_state="FILLED",
                s_code="0",
                s_msg="ok",
            )
        ),
    )
    await resync_open_positions(
        trade_repository=trade_repo,
        position_manager=pos_mgr,
        exchange_adapter=adapter,
        orchestrator=orch,
    )
    adapter.modify_sl_tp.assert_awaited_once()
    adapter.close_position.assert_awaited_once()
    orch.on_exchange_error.assert_awaited_once()


# 14. Prévention des doubles installations et doubles clôtures d'urgence
@pytest.mark.asyncio
async def test_prevents_double_emergency_close_when_in_flight() -> None:
    adapter = _base_adapter(algos_sequence=[()], modify_succeeded=False, close_succeeded=True)
    engine, pos_mgr, repo, orch, slot, cfg, sig = _make_engine_and_deps(adapter)
    engine._emergency_closing.add("demo-1:BTC-USDT-SWAP:BUY")

    ok = await engine.execute_signal(slot=slot, slot_config=cfg, signal=sig, account_balance=1000.0)
    assert ok is False
    assert adapter.modify_sl_tp.await_count == 1
    adapter.close_position.assert_not_called()
