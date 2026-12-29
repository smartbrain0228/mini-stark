"""
tests/test_telegram_env_isolation.py

Tests dédiés à la simplification et à l'isolation stricte Paper / OKX Demo :
1. Menu principal simplifié (Dashboard, Paper Trading, OKX Demo, Statistiques, Paramètres, Actualiser l'état / Flux).
2. Isolation visuelle complète du menu Paper (zéro référence Demo/LIVE).
3. Isolation visuelle complète du menu OKX Demo (zéro référence Paper/LIVE).
4. Conservation exacte des 3 slots par environnement (paper-01..03 / demo-01..03).
5. Navigation Retour contextuelle cohérente.
6. Protection fonctionnelle : un callback Demo est bloqué dans un contexte Paper, et inversement.
7. LIVE reste strictement bloqué dans tous les menus et callbacks.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from telegram.config_commands import ConfigCommands
from telegram.dashboard_manager import DashboardManager
from telegram.menus import TelegramMenus


def _buttons(markup) -> list[tuple[str, str]]:
    return [
        (btn.text, str(btn.callback_data or ""))
        for row in markup.inline_keyboard
        for btn in row
    ]


def test_main_menu_is_simplified_with_six_clear_entries() -> None:
    btns = _buttons(TelegramMenus.dashboard_menu())
    labels = [t for t, _ in btns]
    callbacks = [cb for _, cb in btns]
    assert len(btns) == 6
    assert "📊 Dashboard" in labels
    assert "📝 Paper Trading" in labels
    assert "🧪 OKX Demo" in labels
    assert "📈 Statistiques" in labels
    assert "⚙️ Paramètres" in labels
    assert "🔄 Actualiser l'état / Flux" in labels
    assert "dash_env:paper" in callbacks
    assert "dash_env:demo" in callbacks
    assert "dash_stats" in callbacks
    assert "dash_settings" in callbacks
    assert "dash_streams" in callbacks


def test_paper_menus_hide_all_demo_and_live_entries() -> None:
    paper_menus = [
        TelegramMenus.environment_dashboard_menu("paper"),
        TelegramMenus.slots_menu_for_env("paper"),
        TelegramMenus.statistics_menu("paper"),
        TelegramMenus.slot_details_menu("paper-01"),
    ]
    for m in paper_menus:
        for text, cb in _buttons(m):
            assert "demo" not in text.lower(), f"Texte DEMO dans menu PAPER : {text!r}"
            assert "demo" not in cb.lower(), f"Callback DEMO dans menu PAPER : {cb!r}"
            assert "live" not in text.lower(), f"Texte LIVE dans menu PAPER : {text!r}"
            assert "live" not in cb.lower(), f"Callback LIVE dans menu PAPER : {cb!r}"

    paper_slot_cbs = [cb for _, cb in _buttons(TelegramMenus.slots_menu_for_env("paper"))]
    assert "cfg_slot:paper-01" in paper_slot_cbs
    assert "cfg_slot:paper-02" in paper_slot_cbs
    assert "cfg_slot:paper-03" in paper_slot_cbs
    assert "dash_env:paper" in paper_slot_cbs


def test_demo_menus_hide_all_paper_and_live_entries() -> None:
    demo_menus = [
        TelegramMenus.environment_dashboard_menu("demo"),
        TelegramMenus.slots_menu_for_env("demo"),
        TelegramMenus.statistics_menu("demo"),
        TelegramMenus.slot_details_menu("demo-01"),
    ]
    for m in demo_menus:
        for text, cb in _buttons(m):
            assert "paper" not in text.lower(), f"Texte PAPER dans menu DEMO : {text!r}"
            assert "paper" not in cb.lower(), f"Callback PAPER dans menu DEMO : {cb!r}"
            assert "live" not in text.lower(), f"Texte LIVE dans menu DEMO : {text!r}"
            assert "live" not in cb.lower(), f"Callback LIVE dans menu DEMO : {cb!r}"

    demo_slot_cbs = [cb for _, cb in _buttons(TelegramMenus.slots_menu_for_env("demo"))]
    assert "cfg_slot:demo-01" in demo_slot_cbs
    assert "cfg_slot:demo-02" in demo_slot_cbs
    assert "cfg_slot:demo-03" in demo_slot_cbs
    assert "dash_env:demo" in demo_slot_cbs


def test_contextual_back_buttons_preserve_environment() -> None:
    p_cbs = [cb for _, cb in _buttons(TelegramMenus.slot_details_menu("paper-02"))]
    assert "cfg_env:paper" in p_cbs
    assert "cfg_list" not in p_cbs

    d_cbs = [cb for _, cb in _buttons(TelegramMenus.slot_details_menu("demo-03"))]
    assert "cfg_env:demo" in d_cbs
    assert "cfg_list" not in d_cbs


@pytest.mark.asyncio
async def test_dashboard_blocks_cross_environment_slot_callbacks() -> None:
    dm = DashboardManager()
    dm.set_active_env(42, "paper")

    query_demo = SimpleNamespace(
        data="dash_slot:demo-01",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )
    update_demo = SimpleNamespace(
        callback_query=query_demo,
        effective_user=SimpleNamespace(id=42),
        effective_chat=SimpleNamespace(id=42),
    )
    with patch("telegram.dashboard_manager.is_authorized", return_value=True):
        await dm.handle_callback(update_demo, None)

    query_demo.answer.assert_awaited_once()
    assert query_demo.answer.await_args.kwargs.get("show_alert") is True
    assert "demo-01" in query_demo.answer.await_args.args[0]
    query_demo.edit_message_text.assert_not_awaited()

    # Inversement : depuis le contexte DEMO, un slot PAPER est bloqué
    dm.set_active_env(42, "demo")
    query_paper = SimpleNamespace(
        data="dash_slot_act:paper-01:start",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )
    update_paper = SimpleNamespace(
        callback_query=query_paper,
        effective_user=SimpleNamespace(id=42),
        effective_chat=SimpleNamespace(id=42),
    )
    with patch("telegram.dashboard_manager.is_authorized", return_value=True):
        await dm.handle_callback(update_paper, None)

    assert query_paper.answer.await_args.kwargs.get("show_alert") is True
    assert "paper-01" in query_paper.answer.await_args.args[0]


@pytest.mark.asyncio
async def test_config_commands_block_cross_environment_and_live_callbacks() -> None:
    repo = SimpleNamespace(get=AsyncMock(), update=AsyncMock())
    cmd = ConfigCommands(repository=repo, trade_repository=None, orchestrator=None)
    cmd._set_active_env(77, "paper")

    q_cross = SimpleNamespace(
        data="cfg_set:demo-01:leverage:10",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )
    u_cross = SimpleNamespace(
        callback_query=q_cross,
        effective_user=SimpleNamespace(id=77),
        effective_chat=SimpleNamespace(id=77),
    )
    with patch("telegram.config_commands.is_authorized", return_value=True):
        await cmd.handle_callback(u_cross, None)

    assert q_cross.answer.await_args.kwargs.get("show_alert") is True
    assert "demo-01" in q_cross.answer.await_args.args[0]
    repo.update.assert_not_awaited()

    q_live = SimpleNamespace(
        data="cfg_slot:live-01",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )
    u_live = SimpleNamespace(
        callback_query=q_live,
        effective_user=SimpleNamespace(id=77),
        effective_chat=SimpleNamespace(id=77),
    )
    with patch("telegram.config_commands.is_authorized", return_value=True):
        await cmd.handle_callback(u_live, None)

    assert q_live.answer.await_args.kwargs.get("show_alert") is True
    assert "LIVE" in q_live.answer.await_args.args[0]


@pytest.mark.asyncio
async def test_dashboard_stats_and_settings_navigation() -> None:
    dm = DashboardManager()

    # Stats global selector
    q_stats = SimpleNamespace(data="dash_stats", answer=AsyncMock(), edit_message_text=AsyncMock())
    u_stats = SimpleNamespace(callback_query=q_stats, effective_user=SimpleNamespace(id=1), effective_chat=SimpleNamespace(id=1))
    with patch("telegram.dashboard_manager.is_authorized", return_value=True):
        await dm.handle_callback(u_stats, None)
    assert "STATISTIQUES" in q_stats.edit_message_text.await_args.kwargs["text"]

    # Stats PAPER sets context
    q_p = SimpleNamespace(data="dash_stats_env:paper", answer=AsyncMock(), edit_message_text=AsyncMock())
    u_p = SimpleNamespace(callback_query=q_p, effective_user=SimpleNamespace(id=1), effective_chat=SimpleNamespace(id=1))
    with patch("telegram.dashboard_manager.is_authorized", return_value=True):
        await dm.handle_callback(u_p, None)
    assert dm.get_active_env(1) == "paper"
    assert "PAPER TRADING" in q_p.edit_message_text.await_args.kwargs["text"]

    # Settings
    q_set = SimpleNamespace(data="dash_settings", answer=AsyncMock(), edit_message_text=AsyncMock())
    u_set = SimpleNamespace(callback_query=q_set, effective_user=SimpleNamespace(id=1), effective_chat=SimpleNamespace(id=1))
    with patch("telegram.dashboard_manager.is_authorized", return_value=True):
        await dm.handle_callback(u_set, None)
    assert "PARAMÈTRES" in q_set.edit_message_text.await_args.kwargs["text"]


def test_no_global_legacy_routes_in_paper_and_demo_menus() -> None:
    paper_menus = [
        TelegramMenus.environment_dashboard_menu("paper"),
        TelegramMenus.slots_menu_for_env("paper"),
        TelegramMenus.statistics_menu("paper"),
        TelegramMenus.slot_details_menu("paper-01"),
        TelegramMenus.slot_detail_menu("paper-01", "STOPPED"),
        TelegramMenus.positions_menu([], filter_env="paper"),
        TelegramMenus.position_close_confirm_menu("paper-01", "BTCUSDT"),
    ]
    for m in paper_menus:
        for text, cb in _buttons(m):
            assert cb != "cfg_configured_slots"
            assert cb != "dash_positions:all"
            assert cb != "cfg_list"
            assert cb != "dash_signals"
            assert "demo" not in cb.lower()

    demo_menus = [
        TelegramMenus.environment_dashboard_menu("demo"),
        TelegramMenus.slots_menu_for_env("demo"),
        TelegramMenus.statistics_menu("demo"),
        TelegramMenus.slot_details_menu("demo-01"),
        TelegramMenus.slot_detail_menu("demo-01", "STOPPED"),
        TelegramMenus.positions_menu([], filter_env="demo"),
        TelegramMenus.position_close_confirm_menu("demo-01", "BTCUSDT"),
    ]
    for m in demo_menus:
        for text, cb in _buttons(m):
            assert cb != "cfg_configured_slots"
            assert cb != "dash_positions:all"
            assert cb != "cfg_list"
            assert cb != "dash_signals"
            assert "paper" not in cb.lower()


def test_position_close_cancel_and_back_preserve_environment() -> None:
    p_cancel = [cb for _, cb in _buttons(TelegramMenus.position_close_confirm_menu("paper-01", "BTCUSDT"))]
    assert "dash_positions:paper" in p_cancel
    assert "dash_positions:all" not in p_cancel

    d_cancel = [cb for _, cb in _buttons(TelegramMenus.position_close_confirm_menu("demo-02", "ETHUSDT"))]
    assert "dash_positions:demo" in d_cancel
    assert "dash_positions:all" not in d_cancel

    # slots_env_menu ne expose plus cfg_configured_slots
    env_cbs = [cb for _, cb in _buttons(TelegramMenus.slots_env_menu(demo_active=1, paper_active=1))]
    assert "cfg_configured_slots" not in env_cbs


def test_market_streams_and_configured_slots_menus_stay_contextual() -> None:
    ms_p = [cb for _, cb in _buttons(TelegramMenus.market_streams_menu("paper"))]
    assert "dash_env:paper" in ms_p
    assert "cfg_list" not in ms_p

    ms_global = [cb for _, cb in _buttons(TelegramMenus.market_streams_menu())]
    assert "dash_home" in ms_global
    assert "cfg_list" not in ms_global

    cs_d = [cb for _, cb in _buttons(TelegramMenus.configured_slots_menu([], "demo"))]
    assert "dash_env:demo" in cs_d
    assert "cfg_list" not in cs_d


def test_format_slot_display_and_streams_support_none_profile_with_timeframe_roles() -> None:
    from config.mode import TradingMode
    from config.risk_profiles import RiskType
    from config.strategies import get_strategy
    from core.models.slot_config import SlotConfig
    from core.models.timeframe_roles import TimeframeRoleConfig
    from core.slot_registry import get_slot

    cfg = SlotConfig(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=None,
        timeframe_roles=TimeframeRoleConfig(
            roles={"context": "4h", "liquidity": "15m", "structure": "15m", "entry": "15m"},
            trigger_role="entry",
        ),
        execution_mode=TradingMode.AUTO,
        capital_max=150.0,
        risk_type=RiskType.FIXED,
        risk_max=10.0,
        leverage_max=5,
        paper_initial_capital=1000.0,
    )
    cmd = ConfigCommands(repository=SimpleNamespace(), trade_repository=None, orchestrator=None)
    streams_text = cmd._format_slot_streams_block(cfg)
    assert "Spot HTF (4H)" in streams_text
    assert "Futures HTF (4H)" in streams_text
    assert "Futures LTF (15M)" in streams_text

    display_text = cmd._format_slot_display(slot=get_slot("paper-01"), config=cfg)
    assert "📝 PAPER (Virtuel)" in display_text
    assert "4H" in display_text
    assert "15M" in display_text
