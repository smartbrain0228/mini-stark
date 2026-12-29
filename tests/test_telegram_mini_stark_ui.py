"""
tests/test_telegram_mini_stark_ui.py

Tests ciblés vérifiant l'adaptation complète de l'interface Telegram à Mini-Stark :
1. Aucun bouton LIVE cliquable dans les menus.
2. Exactement 3 slots PAPER (paper-01..03).
3. Exactement 3 slots OKX DEMO (demo-01..03).
4. Aucun affichage des anciennes limites 10/10/5 ou 15 slots.
5. Strategy_3 non sélectionnable (ni menu ni callback direct).
6. /pnl ne provoque plus de TypeError.
7. /pnl distingue PAPER et OKX DEMO (aucune donnée LIVE).
8. /capital respecte l'isolation PAPER / DEMO et bloque LIVE.
9. Callbacks Dashboard / Capital rejettent LIVE proprement.
10. Aucune possibilité d'activer LIVE depuis Telegram.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.trading_mode import TradingEnvironment
from telegram.admin_commands import AdminCommands
from telegram.capital_commands import CapitalCommands
from telegram.dashboard_manager import DashboardManager
from telegram.menus import TelegramMenus
from telegram.statistics_commands import StatisticsCommands
from telegram.system_commands import SystemCommands


def _all_buttons(markup) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for row in markup.inline_keyboard:
        for btn in row:
            out.append((btn.text, str(btn.callback_data or "")))
    return out


# 1. Aucun bouton LIVE cliquable dans aucun menu principal
def test_no_clickable_live_buttons_in_menus() -> None:
    menus = [
        TelegramMenus.dashboard_menu(),
        TelegramMenus.slots_menu(),
        TelegramMenus.slots_env_menu(demo_active=1, paper_active=2),
        TelegramMenus.capital_menu("all"),
        TelegramMenus.capital_menu("paper"),
        TelegramMenus.capital_menu("demo"),
        TelegramMenus.positions_menu([], filter_env="all"),
        TelegramMenus.environment_dashboard_menu("paper"),
        TelegramMenus.environment_dashboard_menu("demo"),
    ]
    for m in menus:
        for text, cb in _all_buttons(m):
            assert "LIVE" not in text.upper(), f"Bouton LIVE trouvé : {text!r}"
            assert ":live" not in cb.lower(), f"Callback LIVE trouvé : {cb!r}"


# 2 & 3. Exactement 3 slots PAPER et 3 slots OKX DEMO
def test_menus_expose_exactly_three_paper_and_three_demo_slots() -> None:
    slots_markup = TelegramMenus.slots_menu()
    cbs = [cb for _, cb in _all_buttons(slots_markup)]
    demo_cbs = [cb for cb in cbs if cb.startswith("cfg_slot:demo-")]
    paper_cbs = [cb for cb in cbs if cb.startswith("cfg_slot:paper-")]
    assert demo_cbs == ["cfg_slot:demo-01", "cfg_slot:demo-02", "cfg_slot:demo-03"]
    assert paper_cbs == ["cfg_slot:paper-01", "cfg_slot:paper-02", "cfg_slot:paper-03"]


# 4. Aucun affichage des anciennes limites 10/10/5 ou 15 slots
def test_no_legacy_10_10_5_or_15_slots_labels() -> None:
    env_menu_texts = " ".join(t for t, _ in _all_buttons(TelegramMenus.slots_env_menu(1, 0, 2)))
    assert "/3 actifs" in env_menu_texts
    assert "/10" not in env_menu_texts
    assert "/5" not in env_menu_texts

    for rel in (
        "telegram/admin_commands.py",
        "telegram/system_commands.py",
        "telegram/dashboard_manager.py",
    ):
        src = (Path(__file__).resolve().parent.parent / rel).read_text(encoding="utf-8")
        assert "15 slots" not in src, f"Mention '15 slots' encore présente dans {rel}"
        assert "10 DEMO / 5 LIVE" not in src, f"Mention '10 DEMO / 5 LIVE' encore présente dans {rel}"


# 5. Strategy_3 non sélectionnable dans le menu et le callback
def test_strategy_3_not_selectable_in_menu_or_callback() -> None:
    strat_menu = TelegramMenus.strategies_choices_menu("paper-01")
    cbs = [cb for _, cb in _all_buttons(strat_menu)]
    assert "cfg_set:paper-01:strategy:strategy_1" in cbs
    assert "cfg_set:paper-01:strategy:strategy_2" in cbs
    assert not any("strategy_3" in cb for cb in cbs)

    cfg_src = (Path(__file__).resolve().parent.parent / "telegram" / "config_commands.py").read_text(encoding="utf-8")
    assert 'if val == "strategy_3":' in cfg_src


# 6 & 7. /pnl ne provoque plus de TypeError et distingue PAPER et OKX DEMO (zéro LIVE)
@pytest.mark.asyncio
async def test_pnl_command_no_type_error_and_separates_paper_demo() -> None:
    fake_snap_paper = SimpleNamespace(
        available_balance=Decimal("1000"),
        total_equity=Decimal("1025"),
        cash_balance=Decimal("1000"),
        unrealized_pnl=Decimal("25"),
        realized_pnl=Decimal("10"),
        frozen_margin=Decimal("0"),
        currency="USDT",
        updated_at=datetime.now(timezone.utc),
    )
    fake_snap_demo = SimpleNamespace(
        available_balance=Decimal("5000"),
        total_equity=Decimal("5050"),
        cash_balance=Decimal("5000"),
        unrealized_pnl=Decimal("50"),
        realized_pnl=Decimal("20"),
        frozen_margin=Decimal("0"),
        currency="USDT",
        updated_at=datetime.now(timezone.utc),
    )
    read_svc = SimpleNamespace(
        get_environment_snapshot=AsyncMock(
            side_effect=lambda env: fake_snap_paper if env == TradingEnvironment.PAPER else fake_snap_demo
        )
    )
    dash = SimpleNamespace(_trading_read_service=read_svc, _capital_service=None)
    stats = StatisticsCommands(dashboard_manager=dash)

    update = SimpleNamespace(message=SimpleNamespace(reply_text=AsyncMock()))
    await stats.pnl(update, SimpleNamespace())

    update.message.reply_text.assert_awaited_once()
    kwargs = update.message.reply_text.call_args.kwargs
    text = kwargs["text"]
    assert "PAPER" in text
    assert "OKX DEMO" in text
    assert "LIVE verrouillé" in text
    assert "LIVE (Réel)" not in text
    assert "LIVE (Production)" not in text
    for _, cb in _all_buttons(kwargs["reply_markup"]):
        assert ":live" not in cb.lower()


# 8 & 10. /capital respecte l'isolation PAPER/DEMO et bloque toute vue LIVE
@pytest.mark.asyncio
async def test_capital_command_blocks_live_and_isolates_paper_demo(monkeypatch: pytest.MonkeyPatch) -> None:
    import telegram.capital_commands as cap_mod

    monkeypatch.setattr(cap_mod, "is_authorized", lambda update: True)
    read_svc = SimpleNamespace(get_environment_snapshot=AsyncMock())
    cmds = CapitalCommands()
    cmds._trading_read_service = read_svc

    query = SimpleNamespace(data="capital_view:live", answer=AsyncMock(), edit_message_text=AsyncMock())
    update = SimpleNamespace(callback_query=query, message=None)
    await cmds.show_capital_report(update, SimpleNamespace(), view_mode="live")

    query.answer.assert_awaited_once()
    assert "verrouillé" in query.answer.call_args.args[0].lower()
    read_svc.get_environment_snapshot.assert_not_awaited()


# 9 & 10. DashboardManager rejette dash_env:live / dash_slots_env:live et limite à 3 slots
@pytest.mark.asyncio
async def test_dashboard_manager_blocks_live_and_shows_only_three_slots(monkeypatch: pytest.MonkeyPatch) -> None:
    import telegram.dashboard_manager as dm_mod

    monkeypatch.setattr(dm_mod, "is_authorized", lambda update: True)
    dm = DashboardManager()

    # Bloquer dash_slots_env:live
    q_live = SimpleNamespace(data="dash_slots_env:live", answer=AsyncMock(), edit_message_text=AsyncMock())
    u_live = SimpleNamespace(callback_query=q_live, message=None)
    await dm.handle_callback(u_live, SimpleNamespace())
    q_live.answer.assert_awaited_once()
    assert "verrouillé" in q_live.answer.call_args.args[0].lower()

    # Exactement 3 slots dans show_slots_list('paper') et ('demo')
    q_paper = SimpleNamespace(edit_message_text=AsyncMock(), message=SimpleNamespace(edit_text=AsyncMock()))
    await dm.show_slots_list(q_paper, "paper")
    paper_markup = q_paper.edit_message_text.call_args.kwargs["reply_markup"]
    paper_slot_cbs = [cb for _, cb in _all_buttons(paper_markup) if cb.startswith("dash_slot:")]
    assert len(paper_slot_cbs) == 3
    assert paper_slot_cbs == ["dash_slot:paper-01", "dash_slot:paper-02", "dash_slot:paper-03"]

    q_demo = SimpleNamespace(edit_message_text=AsyncMock(), message=SimpleNamespace(edit_text=AsyncMock()))
    await dm.show_slots_list(q_demo, "demo")
    demo_markup = q_demo.edit_message_text.call_args.kwargs["reply_markup"]
    demo_slot_cbs = [cb for _, cb in _all_buttons(demo_markup) if cb.startswith("dash_slot:")]
    assert len(demo_slot_cbs) == 3
    assert demo_slot_cbs == ["dash_slot:demo-01", "dash_slot:demo-02", "dash_slot:demo-03"]


# Textes /version et /help mis à jour
@pytest.mark.asyncio
async def test_admin_version_and_system_help_reflect_six_slots() -> None:
    admin = AdminCommands()
    u_admin = SimpleNamespace(message=SimpleNamespace(reply_text=AsyncMock()))
    await admin.version(u_admin, SimpleNamespace())
    assert "6 slots isolés (3 PAPER / 3 OKX DEMO — LIVE verrouillé)" in u_admin.message.reply_text.call_args.kwargs["text"]

    system = SystemCommands()
    u_sys = SimpleNamespace(message=SimpleNamespace(reply_text=AsyncMock()))
    await system.help(u_sys, SimpleNamespace())
    assert "6 slots isolés (3 PAPER / 3 OKX DEMO — LIVE verrouillé)" in u_sys.message.reply_text.call_args.kwargs["text"]
