"""
tests/test_sizing_parity_paper_demo.py

Tests comparatifs de parité du dimensionnement dynamique entre Paper Trading
et OKX Demo autour du moteur commun `compute_sizing_for_slot()`.

Vérifie (BUY et SELL) :
- Capital engagé identique.
- Levier appliqué identique (plus petit entier sûr <= leverage_max).
- Notionnel cohérent (`margin_used * applied_leverage`).
- Risque au SL et frais pris en compte.
- Rejet sur balance insuffisante ou risque trop faible (`< 1 USDT`).
- Respect des plafonds `capital_max` et `leverage_max`.
- Conversion ultérieure en contrats OKX SWAP (`ctVal`, `lotSz`, `minSz`, `ROUND_DOWN`).
- `ExecutionEngine.execute_signal()` transmet exactement la quantité et le levier communs.

Aucun ordre réseau OKX, aucune base réelle `data/*.db`.
"""

from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

# Contourne le cycle d'import préexistant en test isolé.
import market.candles  # noqa: F401

from config.risk_profiles import RiskType
from config.trading_mode import TradingEnvironment
from execution.execution_engine import ExecutionEngine
from execution.trade_manager import TradeManager
from market.okx_instruments import (
    OkxInstrumentError,
    OkxSwapInstrument,
    base_quantity_to_contracts,
    contracts_to_base_quantity,
    normalize_contracts_to_lot,
    validate_min_size,
)
from paper.fees import PAPER_ENTRY_FEE_RATE, PAPER_EXIT_FEE_RATE
from risk_management.dynamic_sizing import (
    DEFAULT_SIZING_ENTRY_FEE_RATE,
    DEFAULT_SIZING_EXIT_FEE_RATE,
    compute_sizing_for_slot,
)
from strategy.models import SignalStatus, TradePlan, TradeSide


def _slot_cfg(
    *,
    capital_max: float = 200.0,
    leverage_max: int = 7,
    risk_type: RiskType = RiskType.FIXED,
    risk_max: float = 20.0,
) -> SimpleNamespace:
    return SimpleNamespace(
        slot_id="slot-test",
        asset_symbol="BTCUSDT",
        strategy="strategy_1",
        strategy_timeframe_profile=None,
        capital_max=capital_max,
        leverage_max=leverage_max,
        risk_type=risk_type,
        risk_max=risk_max,
        max_positions=1,
        max_trades=None,
    )


def _plan(side: TradeSide, entry: float = 100.0, sl: float | None = None, tp: float | None = None) -> TradePlan:
    if side == TradeSide.BUY:
        sl = 95.0 if sl is None else sl
        tp = 115.0 if tp is None else tp
        risk = entry - sl
        reward = tp - entry
    else:
        sl = 105.0 if sl is None else sl
        tp = 85.0 if tp is None else tp
        risk = sl - entry
        reward = entry - tp
    return TradePlan(
        side=side,
        entry_price=entry,
        stop_loss=sl,
        take_profit=tp,
        risk_per_unit=risk,
        reward_per_unit=reward,
        reward_risk_ratio=reward / risk,
    )


@pytest.mark.parametrize("side", [TradeSide.BUY, TradeSide.SELL])
def test_paper_and_demo_sizing_identical(side: TradeSide) -> None:
    cfg = _slot_cfg(capital_max=200.0, leverage_max=7, risk_type=RiskType.FIXED, risk_max=20.0)
    plan = _plan(side, entry=100.0)

    paper_res = compute_sizing_for_slot(
        slot_config=cfg,
        trade_plan=plan,
        available_balance=Decimal("1000"),
        entry_fee_rate=PAPER_ENTRY_FEE_RATE,
        exit_fee_rate=PAPER_EXIT_FEE_RATE,
    )
    demo_res = compute_sizing_for_slot(
        slot_config=cfg,
        trade_plan=plan,
        available_balance=Decimal("1000"),
        entry_fee_rate=DEFAULT_SIZING_ENTRY_FEE_RATE,
        exit_fee_rate=DEFAULT_SIZING_EXIT_FEE_RATE,
    )

    assert paper_res.accepted is True and demo_res.accepted is True
    assert paper_res == demo_res
    assert paper_res.margin_used <= Decimal("200")
    assert 1 <= paper_res.applied_leverage <= 7
    assert paper_res.notional_value == paper_res.margin_used * Decimal(paper_res.applied_leverage)
    assert paper_res.max_loss_with_fees <= Decimal("20") + Decimal("1e-9")


@pytest.mark.parametrize("side", [TradeSide.BUY, TradeSide.SELL])
def test_sizing_respects_lower_capital_and_leverage_ceilings(side: TradeSide) -> None:
    cfg = _slot_cfg(capital_max=500.0, leverage_max=10, risk_type=RiskType.FIXED, risk_max=5.0)
    plan = _plan(side, entry=100.0)

    res = compute_sizing_for_slot(
        slot_config=cfg,
        trade_plan=plan,
        available_balance=Decimal("1000"),
    )
    assert res.accepted is True
    # Capital et levier réels peuvent être strictement inférieurs aux plafonds.
    assert res.margin_used < Decimal("500")
    assert res.applied_leverage == 1


@pytest.mark.parametrize("side", [TradeSide.BUY, TradeSide.SELL])
def test_sizing_rejects_insufficient_balance_and_below_min_capital(side: TradeSide) -> None:
    cfg = _slot_cfg(capital_max=200.0, leverage_max=7, risk_type=RiskType.FIXED, risk_max=20.0)
    plan = _plan(side, entry=100.0)

    # Balance insuffisante pour couvrir marge + frais d'entrée
    low_bal = compute_sizing_for_slot(slot_config=cfg, trade_plan=plan, available_balance=Decimal("0.5"))
    assert low_bal.accepted is False

    # Risque trop faible => capital engagé < 1 USDT
    tiny_cfg = _slot_cfg(capital_max=200.0, leverage_max=1, risk_type=RiskType.FIXED, risk_max=0.01)
    tiny_res = compute_sizing_for_slot(slot_config=tiny_cfg, trade_plan=plan, available_balance=Decimal("1000"))
    assert tiny_res.accepted is False


def test_okx_swap_contract_conversion_respects_ctval_lotsz_minsz() -> None:
    inst = OkxSwapInstrument(
        inst_id="BTC-USDT-SWAP",
        uly="BTC-USDT",
        base_ccy="BTC",
        quote_ccy="USDT",
        settle_ccy="USDT",
        ct_val=Decimal("0.01"),
        ct_val_ccy="BTC",
        ct_mult=Decimal("1"),
        lot_sz=Decimal("1"),
        min_sz=Decimal("1"),
        tick_sz=Decimal("0.1"),
        state="live",
        ct_type="linear",
        lever=Decimal("100"),
    )
    # Quantité calculée = 0.055 BTC => 5.5 contrats -> arrondi DOWN à 5 contrats (0.05 BTC)
    plan = _plan(TradeSide.BUY, entry=50000.0, sl=49000.0, tp=53000.0)
    cfg = _slot_cfg(capital_max=5000.0, leverage_max=5, risk_type=RiskType.FIXED, risk_max=60.0)
    common = compute_sizing_for_slot(slot_config=cfg, trade_plan=plan, available_balance=Decimal("10000"))
    assert common.accepted is True

    raw_contracts = base_quantity_to_contracts(
        inst,
        common.quantity,
        reference_price=Decimal("50000"),
    )
    contracts = normalize_contracts_to_lot(inst, raw_contracts)
    validate_min_size(inst, contracts)
    converted_base = contracts_to_base_quantity(
        inst,
        contracts,
        reference_price=Decimal("50000"),
    )
    assert contracts % inst.lot_sz == Decimal("0")
    assert contracts >= inst.min_sz
    # L'arrondi DOWN garantit que le notionnel / risque OKX ne dépasse jamais le calcul commun.
    assert converted_base <= common.quantity

    # Quantité trop petite (< minSz) => rejet explicite par base_quantity_to_contracts
    with pytest.raises(OkxInstrumentError):
        base_quantity_to_contracts(inst, Decimal("0.005"), reference_price=Decimal("50000"))


@pytest.mark.asyncio
@pytest.mark.parametrize("side", [TradeSide.BUY, TradeSide.SELL])
async def test_demo_execution_engine_forwards_common_sizing_to_adapter(side: TradeSide) -> None:
    cfg = _slot_cfg(capital_max=200.0, leverage_max=7, risk_type=RiskType.FIXED, risk_max=20.0)
    plan = _plan(side, entry=100.0)
    expected = compute_sizing_for_slot(
        slot_config=cfg,
        trade_plan=plan,
        available_balance=Decimal("1000"),
    )
    assert expected.accepted is True

    adapter = SimpleNamespace(
        has_active_order_for_slot=AsyncMock(return_value=False),
        place_order=AsyncMock(
            return_value=SimpleNamespace(
                succeeded=False,
                lifecycle_state="REJECTED",
                cl_ord_id="cid-1",
                ord_id="oid-1",
                inst_id="BTC-USDT-SWAP",
                s_code="1",
                s_msg="mock stop",
                error_message="mock stop",
            )
        ),
    )
    pos_mgr = SimpleNamespace(exists=lambda slot, symbol: False, count_for_slot=lambda slot: 0)
    risk = SimpleNamespace(validate=lambda trade_plan: True)
    trade_repo = SimpleNamespace(count_executed_trades_for_slot=AsyncMock(return_value=0))
    tm = TradeManager(exchange_adapter=adapter)  # type: ignore[arg-type]

    engine = ExecutionEngine(
        position_manager=pos_mgr,  # type: ignore[arg-type]
        risk_manager=risk,  # type: ignore[arg-type]
        trade_manager=tm,
        trade_repository=trade_repo,  # type: ignore[arg-type]
        exchange_adapter=adapter,  # type: ignore[arg-type]
    )
    slot = SimpleNamespace(slot_id="demo-01", trading_mode=TradingEnvironment.DEMO)
    sig = SimpleNamespace(status=SignalStatus.READY, trade_plan=plan)

    await engine.execute_signal(slot=slot, slot_config=cfg, signal=sig, account_balance=1000.0)

    adapter.place_order.assert_awaited_once()
    call_kwargs = adapter.place_order.call_args.kwargs
    assert call_kwargs["risk_manager_quantity"] == expected.quantity
    assert call_kwargs["applied_leverage"] == expected.applied_leverage
