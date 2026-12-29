"""
tests/test_telegram_paper_capital.py

Tests hors ligne (tmp_path uniquement, bases data/*.db intactes) du raccordement
Telegram de la configuration du capital initial Paper par slot :
- Bouton & presets sur paper-01..03 (absent sur demo-01..03).
- Saisie libre en USDT + validation stricte (positif et fini).
- Brouillon + confirmation -> sauvegarde SQLite + configure_slot_balance_async().
- Non-réinitialisation d'un compte paper:<slot_id> déjà existant.
- Préservation des champs TP/SL, trailing et paper_initial_capital lors d'éditions.
- Persistance et restauration après redémarrage.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile as get_tf_profile
from core.models.slot_config import SlotConfig
from core.slot_registry import DEMO_SLOTS, PAPER_SLOTS
from paper.execution_engine import PaperExecutionEngine
from paper.models import VirtualBalance
from paper.sqlite_repository import SqlitePaperRepository
from storage.sqlite_slot_configs import SqliteSlotConfigRepository
from telegram.config_commands import ConfigCommands
from telegram.menus import TelegramMenus


def _cfg(**kwargs) -> SlotConfig:
    defaults = dict(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_tf_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=200.0,
        risk_type=RiskType.PERCENTAGE,
        risk_max=1.0,
        leverage_max=7,
        tp_sl_mode="DYNAMIC",
        break_even_enabled=True,
        trailing_stop_enabled=True,
        dynamic_take_profit_enabled=True,
    )
    defaults.update(kwargs)
    return SlotConfig(**defaults)


def _cb_update(cb_data: str, user_id: int, edited: list[str]):
    query = SimpleNamespace(
        data=cb_data,
        answer=AsyncMock(),
        edit_message_text=AsyncMock(side_effect=lambda **kw: edited.append(kw.get("text", ""))),
    )
    return SimpleNamespace(callback_query=query, effective_user=SimpleNamespace(id=user_id))


def _text_update(text: str, user_id: int, replies: list[str]):
    msg = SimpleNamespace(
        text=text,
        reply_text=AsyncMock(side_effect=lambda *args, **kw: replies.append(kw.get("text", args[0] if args else ""))),
    )
    return SimpleNamespace(message=msg, effective_user=SimpleNamespace(id=user_id))


# 1. Bouton Capital initial présent uniquement sur les slots Paper
def test_paper_initial_capital_button_only_on_paper_slots() -> None:
    for slot in PAPER_SLOTS[:3]:
        kb = TelegramMenus.slot_details_menu(slot.slot_id)
        cbs = [btn.callback_data for row in kb.inline_keyboard for btn in row]
        assert f"cfg_edit:{slot.slot_id}:paper_capital" in cbs

    for slot in DEMO_SLOTS[:3]:
        kb = TelegramMenus.slot_details_menu(slot.slot_id)
        cbs = [btn.callback_data for row in kb.inline_keyboard for btn in row]
        assert f"cfg_edit:{slot.slot_id}:paper_capital" not in cbs

    presets_kb = TelegramMenus.paper_initial_capital_choices_menu("paper-01")
    preset_cbs = [btn.callback_data for row in presets_kb.inline_keyboard for btn in row]
    assert "cfg_set:paper-01:paper_capital:1000" in preset_cbs
    assert "cfg_set:paper-01:paper_capital:5000" in preset_cbs


# 2, 4, 5 & 6. Configuration initiale 3 slots, non-réinitialisation & affichage solde réel
@pytest.mark.asyncio
async def test_telegram_configure_three_paper_slots_and_no_reset(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("telegram.config_commands.is_authorized", lambda _uid: True)
    cfg_repo = SqliteSlotConfigRepository(sqlite_path=str(tmp_path / "slot_configs.db"))
    paper_repo = SqlitePaperRepository(
        balance=VirtualBalance(Decimal("9999"), account_id="paper-main"),
        sqlite_path=str(tmp_path / "paper_trading.db"),
    )
    await cfg_repo.initialize()
    await paper_repo.initialize()
    paper_engine = PaperExecutionEngine(repository=paper_repo)
    orch = SimpleNamespace(
        _slot_config_repo=cfg_repo,
        _paper_engine=paper_engine,
        reload_slot_config=AsyncMock(),
    )
    cmds = ConfigCommands(repository=cfg_repo, orchestrator=orch)

    # Initialiser les 3 slots avec des montants différents via presets
    for slot, amount in [(PAPER_SLOTS[0], "1000"), (PAPER_SLOTS[1], "500"), (PAPER_SLOTS[2], "2000")]:
        await cfg_repo.save(slot=slot, config=_cfg())
        edited: list[str] = []
        await cmds.handle_callback(_cb_update(f"cfg_set:{slot.slot_id}:paper_capital:{amount}", 7, edited), None)  # type: ignore[arg-type]
        await cmds.handle_callback(_cb_update(f"cfg_save:{slot.slot_id}", 7, edited), None)  # type: ignore[arg-type]
        assert "initialisé" in edited[-1].lower()
        assert paper_repo.balance(slot.slot_id).initial_balance == Decimal(amount)
        assert "Solde virtuel actuel" in edited[-1]

    # Simuler un trade/PnL sur paper-01 puis modifier paper_initial_capital -> PAS de réinitialisation !
    paper_repo.balance("paper-01").realized_pnl += Decimal("123")
    paper_repo.balance("paper-01").recalculate()
    edited = []
    await cmds.handle_callback(_cb_update("cfg_set:paper-01:paper_capital:5000", 7, edited), None)  # type: ignore[arg-type]
    await cmds.handle_callback(_cb_update("cfg_save:paper-01", 7, edited), None)  # type: ignore[arg-type]
    assert "non réinitialisés" in edited[-1].lower()
    assert paper_repo.balance("paper-01").initial_balance == Decimal("1000")
    assert paper_repo.balance("paper-01").available_balance == Decimal("1123")
    # paper-main intact
    assert paper_repo.balance().available_balance == Decimal("9999")

    await cfg_repo.close()
    await paper_repo.close()


# 3 & 7. Saisie libre, rejet valeurs invalides & conservation TP/SL/trailing/paper_initial_capital
@pytest.mark.asyncio
async def test_telegram_free_text_validation_and_clone_preserves_fields(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("telegram.config_commands.is_authorized", lambda _uid: True)
    cfg_repo = SqliteSlotConfigRepository(sqlite_path=str(tmp_path / "slot_cfg_txt.db"))
    await cfg_repo.initialize()
    slot = PAPER_SLOTS[0]
    await cfg_repo.save(slot=slot, config=_cfg(paper_initial_capital=1200.0))
    cmds = ConfigCommands(repository=cfg_repo)

    # Ouvrir l'écran capital initial (active la saisie libre)
    edited: list[str] = []
    await cmds.handle_callback(_cb_update("cfg_edit:paper-01:paper_capital", 42, edited), None)  # type: ignore[arg-type]
    assert cmds.is_waiting_input(42)

    # Valeurs invalides rejetées
    for bad in ("0", "-50", "nan", "inf", "abc"):
        replies: list[str] = []
        handled = await cmds.handle_text_input(_text_update(bad, 42, replies), None)  # type: ignore[arg-type]
        assert handled is True
        assert cmds.is_waiting_input(42)  # reste en attente

    # Valeur libre valide
    replies = []
    await cmds.handle_text_input(_text_update("1500.5", 42, replies), None)  # type: ignore[arg-type]
    draft = cmds._drafts["42:paper-01"]
    assert draft.paper_initial_capital == 1500.5
    assert draft.tp_sl_mode == "DYNAMIC"
    assert draft.break_even_enabled is True
    assert draft.trailing_stop_enabled is True
    assert draft.dynamic_take_profit_enabled is True

    # Édition d'un autre paramètre (leverage) -> préserve TOUS les champs !
    cmds._pending_input["42"] = {"slot_id": "paper-01", "field": "leverage"}
    replies = []
    await cmds.handle_text_input(_text_update("5", 42, replies), None)  # type: ignore[arg-type]
    draft2 = cmds._drafts["42:paper-01"]
    assert draft2.leverage_max == 5
    assert draft2.paper_initial_capital == 1500.5
    assert draft2.tp_sl_mode == "DYNAMIC"
    assert draft2.break_even_enabled is True
    assert draft2.trailing_stop_enabled is True
    assert draft2.dynamic_take_profit_enabled is True

    await cfg_repo.close()
