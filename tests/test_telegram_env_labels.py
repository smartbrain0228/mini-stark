"""
tests/test_telegram_env_labels.py

Tests de non-régression pour les libellés d'environnement Telegram :
- PAPER -> 📝 PAPER (Virtuel), jamais DEMO
- DEMO  -> 🧪 OKX DEMO (Testnet), jamais PAPER
- LIVE  -> 🔴 LIVE (Verrouillé)
- Vérification sur les 3 slots paper-01..03 et les 3 slots demo-01..03
- Vérification sur config_commands, dashboard_manager et capital_commands
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile
from config.trading_mode import TradingEnvironment
from core.models.slot_config import SlotConfig
from core.slot_registry import get_slot
from execution.capital_service import CapitalReportData
from telegram.capital_commands import _format_environment_block, format_capital_report_message
from telegram.config_commands import ConfigCommands
from telegram.dashboard_manager import DashboardManager
from telegram.env_labels import (
    format_environment_badge,
    format_environment_label,
    format_environment_short,
)


def _sample_cfg() -> SlotConfig:
    return SlotConfig(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=100.0,
        risk_type=RiskType.FIXED,
        risk_max=10.0,
        leverage_max=5,
        paper_initial_capital=1000.0,
    )


def test_env_labels_helper_exact_three_states() -> None:
    assert format_environment_label(TradingEnvironment.PAPER) == "📝 PAPER (Virtuel)"
    assert format_environment_label(TradingEnvironment.DEMO) == "🧪 OKX DEMO (Testnet)"
    assert format_environment_label(TradingEnvironment.LIVE) == "🔴 LIVE (Verrouillé)"
    assert format_environment_short(TradingEnvironment.PAPER) == "📝 PAPER"
    assert format_environment_short(TradingEnvironment.DEMO) == "🧪 OKX DEMO"
    assert format_environment_short(TradingEnvironment.LIVE) == "🔴 LIVE"
    assert format_environment_badge(TradingEnvironment.PAPER) == "📝"
    assert format_environment_badge(TradingEnvironment.DEMO) == "🧪"
    assert format_environment_badge(TradingEnvironment.LIVE) == "🔴"
    with pytest.raises(ValueError):
        format_environment_label("paper")  # type: ignore[arg-type]


@pytest.mark.parametrize("slot_id", ["paper-01", "paper-02", "paper-03"])
def test_config_display_paper_slots_never_show_demo(slot_id: str) -> None:
    cmd = ConfigCommands(repository=SimpleNamespace(), trade_repository=None, orchestrator=None)
    text = cmd._format_slot_display(slot=get_slot(slot_id), config=_sample_cfg())
    assert "📝 PAPER (Virtuel)" in text
    assert "DEMO" not in text.upper()
    assert "LIVE" not in text.upper()


@pytest.mark.parametrize("slot_id", ["demo-01", "demo-02", "demo-03"])
def test_config_display_demo_slots_never_show_paper(slot_id: str) -> None:
    cmd = ConfigCommands(repository=SimpleNamespace(), trade_repository=None, orchestrator=None)
    text = cmd._format_slot_display(slot=get_slot(slot_id), config=_sample_cfg())
    assert "🧪 OKX DEMO (Testnet)" in text
    assert "PAPER" not in text.upper()
    assert "LIVE" not in text.upper()


def test_config_display_live_slot_stays_labeled_locked() -> None:
    cmd = ConfigCommands(repository=SimpleNamespace(), trade_repository=None, orchestrator=None)
    text = cmd._format_slot_display(slot=get_slot("live-11"), config=_sample_cfg())
    assert "🔴 LIVE (Verrouillé)" in text


@pytest.mark.asyncio
async def test_dashboard_confirmations_use_exact_environment_labels() -> None:
    dm = DashboardManager()

    # prompt_slot_action PAPER
    q_paper = SimpleNamespace(edit_message_text=AsyncMock(), answer=AsyncMock())
    await dm.prompt_slot_action(q_paper, "paper-01", "start")
    txt_p = q_paper.edit_message_text.await_args.kwargs["text"]
    assert "📝 PAPER (Virtuel)" in txt_p
    assert "DEMO" not in txt_p.upper()

    # prompt_slot_action DEMO
    q_demo = SimpleNamespace(edit_message_text=AsyncMock(), answer=AsyncMock())
    await dm.prompt_slot_action(q_demo, "demo-01", "start")
    txt_d = q_demo.edit_message_text.await_args.kwargs["text"]
    assert "🧪 OKX DEMO (Testnet)" in txt_d
    assert "PAPER" not in txt_d.upper()

    # prompt_close_position PAPER
    q_close = SimpleNamespace(edit_message_text=AsyncMock(), answer=AsyncMock())
    await dm.prompt_close_position(q_close, "paper-02", "BTCUSDT")
    txt_c = q_close.edit_message_text.await_args.kwargs["text"]
    assert "📝 PAPER" in txt_c
    assert "DEMO" not in txt_c.upper()


def test_capital_report_labels_exact_for_all_three_envs() -> None:
    now = datetime.now(timezone.utc)
    for env, expected in (
        (TradingEnvironment.PAPER, "📝 PAPER (Virtuel)"),
        (TradingEnvironment.DEMO, "🧪 OKX DEMO (Testnet)"),
        (TradingEnvironment.LIVE, "🔴 LIVE (Verrouillé)"),
    ):
        data = CapitalReportData(
            environment=env,
            total_balance=1000.0,
            exchange_available_balance=1000.0,
            capital_occupied=0.0,
            capital_engaged=0.0,
            capital_unengaged=1000.0,
            capital_outside_allocation=0.0,
            realized_pnl=0.0,
            unrealized_pnl=0.0,
            total_pnl=0.0,
            open_positions_count=0,
            active_slots_count=0,
            exchange_status_ok=True,
            error_message=None,
            generated_at=now,
        )
        block = "\n".join(_format_environment_block(data))
        report = format_capital_report_message(data)
        assert expected in block
        assert expected in report
