"""
tests/test_step5_slot_config_and_telegram.py

Tests hors ligne de l'Étape 5 :
- SlotConfig FIXED / DYNAMIC + options indépendantes BE / Trailing / Dynamic TP.
- Validation stricte des combinaisons interdites.
- Migration additive v1 -> v2 de slot_configs.db (tmp_path uniquement) et persistance.
- Isolation entre slots et environnements.
- Interface Telegram (menus, callbacks cfg_edit/cfg_set/cfg_toggle, confirmation, refus).
- Non-impact des changements Telegram sur les snapshots TP/SL existants.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.capital_profiles import get_profile as get_capital_profile
from config.leverage_profiles import get_profile as get_leverage_profile
from config.mode import TradingMode
from config.risk_profiles import RiskProfile, RiskType
from config.strategies import STRATEGIES, get_strategy
from config.timeframe_profiles import get_profile as get_tf_profile
from config.trading_mode import TradingEnvironment
from core.models.slot_config import SlotConfig
from core.slot_registry import DEMO_SLOTS, PAPER_SLOTS
from execution.trade_manager import TradeManager
from risk_management.tp_sl_policy import TpSlMode, TpSlPolicySnapshot
from storage.sqlite_slot_configs import SqliteSlotConfigRepository
from strategy.models import Trade, TradeSide, TradeStatus
from telegram.config_commands import ConfigCommands
from telegram.menus import TelegramMenus


def _make_cfg(**kwargs) -> SlotConfig:
    defaults = dict(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_tf_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=1000.0,
        risk_type=RiskType.PERCENTAGE,
        risk_max=1.0,
        leverage_max=2,
    )
    defaults.update(kwargs)
    return SlotConfig(**defaults)


# 1. Configuration FIXED
def test_slot_config_fixed_disables_all_dynamic_flags() -> None:
    cfg = _make_cfg(tp_sl_mode="FIXED", dynamic_stop_loss_enabled=False, dynamic_take_profit_enabled=False)
    assert cfg.tp_sl_mode == "FIXED"
    assert cfg.break_even_enabled is False
    assert cfg.trailing_stop_enabled is False
    assert cfg.dynamic_stop_loss_enabled is False
    assert cfg.dynamic_take_profit_enabled is False
    assert cfg.to_tp_sl_policy_snapshot() == TpSlPolicySnapshot.fixed()


# 2. Configuration DYNAMIC (Dynamic TP désactivé par défaut)
def test_slot_config_dynamic_defaults_dtp_false() -> None:
    cfg = _make_cfg(tp_sl_mode="DYNAMIC")
    assert cfg.tp_sl_mode == "DYNAMIC"
    assert cfg.break_even_enabled is True
    assert cfg.trailing_stop_enabled is True
    assert cfg.dynamic_take_profit_enabled is False
    snap = cfg.to_tp_sl_policy_snapshot()
    assert snap.mode == TpSlMode.DYNAMIC
    assert snap.enable_break_even is True
    assert snap.enable_trailing_stop is True
    assert snap.enable_dynamic_tp is False


# 3. Options dynamiques indépendantes
def test_slot_config_independent_dynamic_options() -> None:
    be_only = _make_cfg(tp_sl_mode="DYNAMIC", break_even_enabled=True, trailing_stop_enabled=False, dynamic_take_profit_enabled=False)
    assert be_only.to_tp_sl_policy_snapshot().enable_break_even is True
    assert be_only.to_tp_sl_policy_snapshot().enable_trailing_stop is False
    assert be_only.to_tp_sl_policy_snapshot().enable_dynamic_tp is False

    be_and_dtp = _make_cfg(tp_sl_mode="DYNAMIC", break_even_enabled=True, trailing_stop_enabled=False, dynamic_take_profit_enabled=True)
    assert be_and_dtp.to_tp_sl_policy_snapshot().enable_dynamic_tp is True
    assert be_and_dtp.to_tp_sl_policy_snapshot().enable_trailing_stop is False


# 4. Validation des combinaisons interdites
def test_slot_config_rejects_invalid_combinations() -> None:
    with pytest.raises(ValueError, match="Break-Even"):
        _make_cfg(tp_sl_mode="DYNAMIC", break_even_enabled=False, trailing_stop_enabled=True)

    with pytest.raises(ValueError, match="FIXED"):
        _make_cfg(tp_sl_mode="FIXED", break_even_enabled=True)

    with pytest.raises(ValueError, match="FIXED"):
        _make_cfg(tp_sl_mode="FIXED", dynamic_take_profit_enabled=True)

    with pytest.raises(ValueError, match="tp_sl_mode invalide"):
        _make_cfg(tp_sl_mode="INVALID")


# 5. Migration additive v1 -> v2 & persistance après redémarrage
@pytest.mark.asyncio
async def test_slot_configs_v1_to_v2_migration_and_restart(tmp_path: Path) -> None:
    db_path = tmp_path / "slot_configs_v1.db"
    slot_demo = DEMO_SLOTS[0]
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE slot_config_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
        INSERT INTO slot_config_meta VALUES ('schema_version', '1', '2026-01-01T00:00:00+00:00');
        CREATE TABLE slot_configs (
            slot_id TEXT PRIMARY KEY, asset_symbol TEXT NOT NULL, strategy_code TEXT NOT NULL,
            strategy_timeframe_profile_id INTEGER NULL, timeframe_roles_json TEXT NULL,
            execution_mode TEXT NOT NULL, capital_max TEXT NOT NULL, risk_type TEXT NOT NULL,
            risk_max TEXT NOT NULL, leverage_max INTEGER NOT NULL, max_positions INTEGER NOT NULL,
            max_trades INTEGER NULL, dynamic_stop_loss_enabled INTEGER NOT NULL,
            stop_loss_monitor_timeframe TEXT NULL, dynamic_take_profit_enabled INTEGER NOT NULL,
            take_profit_monitor_timeframe TEXT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        INSERT INTO slot_configs VALUES (
            ?, 'BTCUSDT', 'strategy_1', 1, NULL, 'auto', '1000', 'percentage', '1', 2, 1, NULL,
            1, '5m', 0, NULL, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00'
        )
        """,
        (slot_demo.slot_id,),
    )
    conn.commit()
    conn.close()

    repo1 = SqliteSlotConfigRepository(sqlite_path=str(db_path))
    await repo1.initialize()
    loaded = await repo1.get(slot=slot_demo)
    assert loaded is not None
    assert loaded.tp_sl_mode == "DYNAMIC"
    assert loaded.break_even_enabled is True
    assert loaded.trailing_stop_enabled is True
    assert loaded.dynamic_take_profit_enabled is False

    # Sauvegarde d'une configuration FIXED et rechargement après redémarrage
    fixed_cfg = _make_cfg(tp_sl_mode="FIXED", dynamic_stop_loss_enabled=False, dynamic_take_profit_enabled=False)
    await repo1.save(slot=slot_demo, config=fixed_cfg)
    await repo1.close()

    repo2 = SqliteSlotConfigRepository(sqlite_path=str(db_path))
    await repo2.initialize()
    reloaded = await repo2.get(slot=slot_demo)
    assert reloaded is not None
    assert reloaded.tp_sl_mode == "FIXED"
    assert reloaded.break_even_enabled is False
    assert reloaded.trailing_stop_enabled is False
    await repo2.close()


# 6. Isolation entre environnements (DEMO vs PAPER) et entre slots
@pytest.mark.asyncio
async def test_slot_and_environment_isolation(tmp_path: Path) -> None:
    repo = SqliteSlotConfigRepository(sqlite_path=str(tmp_path / "iso.db"))
    await repo.initialize()
    demo_slot = DEMO_SLOTS[0]
    paper_slot = PAPER_SLOTS[0]

    await repo.save(slot=demo_slot, config=_make_cfg(tp_sl_mode="FIXED", dynamic_stop_loss_enabled=False))
    await repo.save(slot=paper_slot, config=_make_cfg(tp_sl_mode="DYNAMIC", break_even_enabled=True, trailing_stop_enabled=False))

    d_cfg = await repo.get(slot=demo_slot)
    p_cfg = await repo.get(slot=paper_slot)
    assert d_cfg is not None and d_cfg.tp_sl_mode == "FIXED"
    assert p_cfg is not None and p_cfg.tp_sl_mode == "DYNAMIC"
    assert p_cfg.trailing_stop_enabled is False
    await repo.close()


# 7. Menus & callbacks Telegram (mode, BE, Trailing, refus combinaison invalide)
@pytest.mark.asyncio
async def test_telegram_tp_sl_menus_and_callbacks(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("telegram.config_commands.is_authorized", lambda _uid: True)
    repo = SqliteSlotConfigRepository(sqlite_path=str(tmp_path / "tg.db"))
    await repo.initialize()
    cmds = ConfigCommands(repository=repo)
    slot = DEMO_SLOTS[0]
    await repo.save(slot=slot, config=_make_cfg(tp_sl_mode="DYNAMIC", break_even_enabled=True, trailing_stop_enabled=True))

    # Menu de sélection TP/SL
    kb = TelegramMenus.tp_sl_mode_choices_menu(slot.slot_id)
    callbacks = [btn.callback_data for row in kb.inline_keyboard for btn in row]
    assert f"cfg_set:{slot.slot_id}:tp_sl_mode:FIXED" in callbacks
    assert f"cfg_set:{slot.slot_id}:tp_sl_mode:DYNAMIC" in callbacks

    edited_texts: list[str] = []

    async def _call(cb_data: str):
        query = SimpleNamespace(
            data=cb_data,
            answer=AsyncMock(),
            edit_message_text=AsyncMock(side_effect=lambda **kw: edited_texts.append(kw.get("text", ""))),
        )
        update = SimpleNamespace(callback_query=query, effective_user=SimpleNamespace(id=12345))
        await cmds.handle_callback(update, None)  # type: ignore[arg-type]

    # Passer en FIXED via callback
    await _call(f"cfg_set:{slot.slot_id}:tp_sl_mode:FIXED")
    assert "FIXED" in edited_texts[-1]
    draft = cmds._drafts[f"12345:{slot.slot_id}"]
    assert draft.tp_sl_mode == "FIXED"
    assert draft.break_even_enabled is False
    assert draft.trailing_stop_enabled is False

    # Tenter d'activer Trailing en mode FIXED -> refus explicatif
    await _call(f"cfg_toggle:{slot.slot_id}:trail")
    assert "FIXED" in edited_texts[-1]
    assert cmds._drafts[f"12345:{slot.slot_id}"].tp_sl_mode == "FIXED"

    await repo.close()


# 8. Modification Telegram n'affecte jamais un snapshot déjà figé
@pytest.mark.asyncio
async def test_telegram_update_does_not_change_open_position_snapshot() -> None:
    open_trade = Trade(
        slot=DEMO_SLOTS[0],
        symbol="BTCUSDT",
        strategy=STRATEGIES[0],
        timeframe_profile=None,  # type: ignore[arg-type]
        side=TradeSide.BUY,
        status=TradeStatus.OPEN,
        entry_price=Decimal("100"),
        quantity=Decimal("1"),
        initial_stop_loss=Decimal("95"),
        stop_loss=Decimal("95"),
        take_profit=Decimal("115"),
        initial_take_profit=Decimal("115"),
        tp_sl_policy_json=TpSlPolicySnapshot.fixed().to_json(),
        capital_profile=get_capital_profile(1),
        risk_profile=RiskProfile(id=1, type=RiskType.PERCENTAGE, value=1.0, label="1%"),
        leverage_profile=get_leverage_profile(1),
        client_trade_uid="uid-keep",
        created_at=datetime.now(timezone.utc),
    )
    open_trade.id = "tid-keep"

    adapter = SimpleNamespace(modify_stop_loss=AsyncMock(), modify_take_profit=AsyncMock())
    tm = TradeManager(exchange_adapter=adapter)
    new_dynamic_cfg = _make_cfg(tp_sl_mode="DYNAMIC", break_even_enabled=True, trailing_stop_enabled=True, dynamic_take_profit_enabled=True)

    candle = SimpleNamespace(open=100.0, high=106.0, low=100.0, close=105.0, volume=100.0, time=0)
    await tm.manage(trade=open_trade, candles=[candle], config=new_dynamic_cfg)

    assert open_trade.stop_loss == Decimal("95")
    assert open_trade.is_be_reached is False
    adapter.modify_stop_loss.assert_not_called()
    adapter.modify_take_profit.assert_not_called()
