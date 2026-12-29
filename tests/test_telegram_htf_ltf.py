"""
tests/test_telegram_htf_ltf.py

Tests hors ligne (tmp_path uniquement, bases data/*.db intactes) de la
configuration indépendante HTF/LTF par slot dans Telegram :
- 6 slots : paper-01..03 et demo-01..03.
- Mapping : context = HTF, liquidity = structure = entry = LTF.
- Rejet HTF <= LTF et timeframes non supportés par OKX.
- Persistance SQLite & restauration après redémarrage.
- Préservation de timeframe_roles, paper_initial_capital et de tous les flags TP/SL.
- Résolution effective dans StrategyDataPayload via SlotDataResolver.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile as get_tf_profile
from core.models.slot_config import SlotConfig
from core.models.timeframe_roles import TimeframeRoleConfig
from core.slot_registry import DEMO_SLOTS, PAPER_SLOTS
from market.candles import Candle, CandleStore
from market.resolver import SlotDataResolver
from market.subscriptions import MarketType
from storage.sqlite_slot_configs import SqliteSlotConfigRepository
from strategy.definitions import STRATEGY_1_DEFINITION
from telegram.config_commands import ConfigCommands
from telegram.menus import TelegramMenus


def _cfg(**kwargs) -> SlotConfig:
    defaults = dict(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_tf_profile(3),  # 1h / 15m
        execution_mode=TradingMode.AUTO,
        capital_max=200.0,
        risk_type=RiskType.PERCENTAGE,
        risk_max=1.0,
        leverage_max=7,
        tp_sl_mode="DYNAMIC",
        break_even_enabled=True,
        trailing_stop_enabled=True,
        dynamic_take_profit_enabled=True,
        stop_loss_monitor_timeframe="5m",
        take_profit_monitor_timeframe="15m",
        paper_initial_capital=1500.0,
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


# 1. Menus Telegram HTF/LTF
def test_telegram_htf_and_ltf_menus() -> None:
    kb = TelegramMenus.slot_details_menu("paper-01")
    cbs = [btn.callback_data for row in kb.inline_keyboard for btn in row]
    assert "cfg_edit:paper-01:htf" in cbs
    assert "cfg_edit:paper-01:ltf" in cbs

    htf_kb = TelegramMenus.htf_choices_menu("paper-01")
    htf_cbs = [btn.callback_data for row in htf_kb.inline_keyboard for btn in row if btn.callback_data and "cfg_set:" in btn.callback_data]
    assert htf_cbs == [
        f"cfg_set:paper-01:htf:{tf}"
        for tf in ("15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d")
    ]

    ltf_kb = TelegramMenus.ltf_choices_menu("paper-01")
    ltf_cbs = [btn.callback_data for row in ltf_kb.inline_keyboard for btn in row if btn.callback_data and "cfg_set:" in btn.callback_data]
    assert ltf_cbs == [
        f"cfg_set:paper-01:ltf:{tf}"
        for tf in ("1m", "3m", "5m", "15m", "30m", "1h")
    ]


# 2, 3, 6 & 10. Modification indépendante des 6 slots + persistance/redémarrage
@pytest.mark.asyncio
async def test_six_slots_independent_htf_ltf_and_restart(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("telegram.config_commands.is_authorized", lambda _uid: True)
    db_path = str(tmp_path / "slot_configs_htf_ltf.db")
    repo1 = SqliteSlotConfigRepository(sqlite_path=db_path)
    await repo1.initialize()
    cmds = ConfigCommands(repository=repo1)

    desired = [
        (PAPER_SLOTS[0], "4h", "5m"),
        (PAPER_SLOTS[1], "2h", "3m"),
        (PAPER_SLOTS[2], "12h", "15m"),
        (DEMO_SLOTS[0], "6h", "15m"),
        (DEMO_SLOTS[1], "1d", "30m"),
        (DEMO_SLOTS[2], "30m", "1m"),
    ]
    for slot, htf, ltf in desired:
        await repo1.save(slot=slot, config=_cfg())
        edited: list[str] = []
        await cmds.handle_callback(_cb_update(f"cfg_set:{slot.slot_id}:htf:{htf}", 1, edited), None)  # type: ignore[arg-type]
        await cmds.handle_callback(_cb_update(f"cfg_set:{slot.slot_id}:ltf:{ltf}", 1, edited), None)  # type: ignore[arg-type]
        await cmds.handle_callback(_cb_update(f"cfg_save:{slot.slot_id}", 1, edited), None)  # type: ignore[arg-type]

    await repo1.close()

    repo2 = SqliteSlotConfigRepository(sqlite_path=db_path)
    await repo2.initialize()
    for slot, expected_htf, expected_ltf in desired:
        reloaded = await repo2.get(slot=slot)
        assert reloaded is not None
        assert reloaded.timeframe_roles is not None
        assert reloaded.timeframe_roles.get("context") == expected_htf
        assert reloaded.timeframe_roles.get("liquidity") == expected_ltf
        assert reloaded.timeframe_roles.get("structure") == expected_ltf
        assert reloaded.timeframe_roles.get("entry") == expected_ltf
    await repo2.close()


# 4 & 5. Rejet HTF <= LTF et timeframe non supporté
@pytest.mark.asyncio
async def test_rejects_htf_lte_ltf_and_unsupported_timeframe(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("telegram.config_commands.is_authorized", lambda _uid: True)
    repo = SqliteSlotConfigRepository(sqlite_path=str(tmp_path / "reject.db"))
    await repo.initialize()
    slot = PAPER_SLOTS[0]
    await repo.save(slot=slot, config=_cfg())  # 1h / 15m
    cmds = ConfigCommands(repository=repo)

    # HTF = 15m alors que LTF = 15m => rejet
    edited: list[str] = []
    await cmds.handle_callback(_cb_update("cfg_set:paper-01:htf:15m", 5, edited), None)  # type: ignore[arg-type]
    assert "strictement supérieur" in edited[-1].lower()
    assert "5:paper-01" not in cmds._drafts

    # LTF = 1h alors que HTF = 1h => rejet
    edited = []
    await cmds.handle_callback(_cb_update("cfg_set:paper-01:ltf:1h", 5, edited), None)  # type: ignore[arg-type]
    assert "strictement supérieur" in edited[-1].lower()
    assert "5:paper-01" not in cmds._drafts

    # Timeframe non supporté
    edited = []
    await cmds.handle_callback(_cb_update("cfg_set:paper-01:htf:7m", 5, edited), None)  # type: ignore[arg-type]
    assert "non supporté" in edited[-1].lower()
    await repo.close()


# 7 & 8. Préservation de timeframe_roles et de tous les paramètres financiers/TP/SL
@pytest.mark.asyncio
async def test_preserves_timeframe_roles_and_all_fields_on_unrelated_edits(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("telegram.config_commands.is_authorized", lambda _uid: True)
    repo = SqliteSlotConfigRepository(sqlite_path=str(tmp_path / "preserve.db"))
    await repo.initialize()
    slot = PAPER_SLOTS[0]
    custom_roles = TimeframeRoleConfig(
        roles={"context": "4h", "liquidity": "5m", "structure": "5m", "entry": "5m"},
        trigger_role="entry",
    )
    await repo.save(slot=slot, config=_cfg(timeframe_roles=custom_roles, strategy_timeframe_profile=None))
    cmds = ConfigCommands(repository=repo)

    # Édition levier via saisie texte
    cmds._pending_input["9"] = {"slot_id": "paper-01", "field": "leverage"}
    replies: list[str] = []
    await cmds.handle_text_input(_text_update("5", 9, replies), None)  # type: ignore[arg-type]
    draft = cmds._drafts["9:paper-01"]
    assert draft.leverage_max == 5
    assert draft.timeframe_roles == custom_roles
    assert draft.paper_initial_capital == 1500.0
    assert draft.tp_sl_mode == "DYNAMIC"
    assert draft.break_even_enabled is True
    assert draft.trailing_stop_enabled is True
    assert draft.dynamic_stop_loss_enabled is True
    assert draft.dynamic_take_profit_enabled is True
    assert draft.stop_loss_monitor_timeframe == "5m"
    assert draft.take_profit_monitor_timeframe == "15m"

    # Toggle DTP
    edited: list[str] = []
    await cmds.handle_callback(_cb_update("cfg_toggle:paper-01:dtp", 9, edited), None)  # type: ignore[arg-type]
    draft2 = cmds._drafts["9:paper-01"]
    assert draft2.dynamic_take_profit_enabled is False
    assert draft2.timeframe_roles == custom_roles
    assert draft2.paper_initial_capital == 1500.0
    await repo.close()


# 9. Application effective des timeframes dans StrategyDataPayload
def test_slot_data_resolver_applies_custom_htf_ltf_to_payload() -> None:
    store = CandleStore()
    c_4h = Candle(time=1000, open=100.0, high=105.0, low=99.0, close=104.0, volume=10.0)
    c_3m = Candle(time=1060, open=104.0, high=106.0, low=103.0, close=105.0, volume=5.0)
    store.add_candle(symbol="BTCUSDT", timeframe="4h", market_type=MarketType.SPOT, candle=c_4h)
    store.add_candle(symbol="BTCUSDT", timeframe="4h", market_type=MarketType.FUTURES, candle=c_4h)
    store.add_candle(symbol="BTCUSDT", timeframe="3m", market_type=MarketType.FUTURES, candle=c_3m)

    roles = TimeframeRoleConfig(
        roles={"context": "4h", "liquidity": "3m", "structure": "3m", "entry": "3m"},
        trigger_role="entry",
    )
    cfg = _cfg(timeframe_roles=roles, strategy_timeframe_profile=None)
    resolver = SlotDataResolver(store)
    payload = resolver.resolve(
        slot_config=cfg,
        strategy_def=STRATEGY_1_DEFINITION,
    )
    assert payload.context_spot == [c_4h]
    assert payload.context_futures == [c_4h]
    assert payload.liquidity == [c_3m]
    assert payload.structure == [c_3m]
    assert payload.entry == [c_3m]
    assert payload.get_timeframe("context") == "4h"
    assert payload.get_timeframe("entry") == "3m"
