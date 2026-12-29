"""
tests/test_no_bybit_fallback.py

Vérifie la suppression du fallback opérationnel `"BYBIT"` dans `SlotOrchestrator.process_signal()` :
1. `market_data_provider == "OKX_PYTHON"` produit explicitement `exchange="OKX"`.
2. Un fournisseur non supporté lève une `ValueError` explicite (zéro fallback silencieux).
3. Aucune occurrence opérationnelle `"BYBIT"` dans `core/slot_orchestrator.py`.

Aucun ordre OKX, aucune base réelle `data/*.db`.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

# Contourne le cycle d'import préexistant en test isolé.
import market.candles  # noqa: F401

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile as get_tf_profile
from config.trading_mode import TradingEnvironment
from core.slot_orchestrator import SlotOrchestrator, SlotRuntimeState
from paper.execution_engine import PaperExecutionEngine
from paper.models import VirtualBalance
from paper.sqlite_repository import SqlitePaperRepository
from strategy.models import Bias, Signal, SignalStatus, TradePlan, TradeSide


def _make_ready_signal() -> Signal:
    plan = TradePlan(
        side=TradeSide.BUY,
        entry_price=100.0,
        stop_loss=95.0,
        take_profit=115.0,
        risk_per_unit=5.0,
        reward_per_unit=15.0,
        reward_risk_ratio=3.0,
    )
    return Signal(
        status=SignalStatus.READY,
        reason="Test OKX exchange identity",
        strategy=get_strategy("strategy_1"),
        spot_bias=Bias.BULLISH,
        futures_bias=Bias.BULLISH,
        trade_plan=plan,
    )


def _make_paper_slot_config() -> SimpleNamespace:
    return SimpleNamespace(
        slot_id="paper-01",
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_tf_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=200.0,
        leverage_max=5,
        risk_type=RiskType.FIXED,
        risk_max=20.0,
        max_positions=1,
        max_trades=None,
    )


def _make_context(slot, cfg) -> SimpleNamespace:
    return SimpleNamespace(
        slot=slot,
        config=cfg,
        state=SlotRuntimeState.RUNNING,
        admission_epoch=0,
        entry_in_flight=False,
    )


@pytest.mark.asyncio
async def test_okx_provider_produces_exchange_okx_in_paper_order(tmp_path: Path) -> None:
    repo = SqlitePaperRepository(
        balance=VirtualBalance(initial_balance=Decimal("1000")),
        sqlite_path=str(tmp_path / "paper_okx.db"),
    )
    await repo.initialize()
    await repo.configure_slot_balance_async(slot_id="paper-01", initial_balance=Decimal("1000"))
    paper_engine = PaperExecutionEngine(repository=repo)

    orch = SlotOrchestrator(
        execution_engine=None,
        paper_engine=paper_engine,
        risk_manager=SimpleNamespace(validate=lambda trade_plan: True),  # type: ignore[arg-type]
        market_data_provider="OKX_PYTHON",
    )
    slot = SimpleNamespace(slot_id="paper-01", trading_mode=TradingEnvironment.PAPER)
    cfg = _make_paper_slot_config()
    sig = _make_ready_signal()
    orch._slots["paper-01"] = _make_context(slot, cfg)

    ok = await orch.process_signal(
        slot=slot,  # type: ignore[arg-type]
        slot_config=cfg,  # type: ignore[arg-type]
        signal=sig,
    )
    assert ok is True
    orders = repo.pending_orders("BTCUSDT")
    assert len(orders) == 1
    assert orders[0].exchange == "OKX"
    assert orders[0].exchange != "BYBIT"


@pytest.mark.asyncio
async def test_unsupported_provider_raises_explicit_error_no_bybit_fallback(tmp_path: Path) -> None:
    src_path = Path(__file__).resolve().parent.parent / "core" / "slot_orchestrator.py"
    source_text = src_path.read_text(encoding="utf-8")
    assert '"BYBIT"' not in source_text
    assert "'BYBIT'" not in source_text
    assert "Fournisseur de données non supporté" in source_text

    repo = SqlitePaperRepository(
        balance=VirtualBalance(initial_balance=Decimal("1000")),
        sqlite_path=str(tmp_path / "paper_unknown.db"),
    )
    await repo.initialize()
    await repo.configure_slot_balance_async(slot_id="paper-01", initial_balance=Decimal("1000"))
    paper_engine = PaperExecutionEngine(repository=repo)
    paper_engine.submit_signal = AsyncMock()  # type: ignore[method-assign]

    orch = SlotOrchestrator(
        execution_engine=None,
        paper_engine=paper_engine,
        risk_manager=SimpleNamespace(validate=lambda trade_plan: True),  # type: ignore[arg-type]
        market_data_provider="UNKNOWN_EXCHANGE",
    )
    slot = SimpleNamespace(slot_id="paper-01", trading_mode=TradingEnvironment.PAPER)
    cfg = _make_paper_slot_config()
    sig = _make_ready_signal()
    orch._slots["paper-01"] = _make_context(slot, cfg)

    with pytest.raises(ValueError, match="UNKNOWN_EXCHANGE"):
        await orch.process_signal(
            slot=slot,  # type: ignore[arg-type]
            slot_config=cfg,  # type: ignore[arg-type]
            signal=sig,
        )
    paper_engine.submit_signal.assert_not_awaited()
    assert len(repo.pending_orders("BTCUSDT")) == 0
