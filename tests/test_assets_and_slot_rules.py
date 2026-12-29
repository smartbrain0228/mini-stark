"""
tests/test_assets_and_slot_rules.py

Tests hors ligne de l'intégration des 5 actifs et des règles des 3 slots :
- Exactement BTC, ETH, SOL, XRP, BNB dans config/assets.py.
- Résolution OKX Spot & SWAP pour les 5 actifs.
- Menus Telegram : 3 slots DEMO + 3 slots PAPER uniquement, 5 actifs uniquement.
- 3 slots avec 3 actifs différents.
- 3 slots PAPER tous sur BTCUSDT (autorisé).
- Refus des doublons d'instrument entre slots DEMO via Telegram (message explicatif).
- Persistance & restauration SQLite après redémarrage (tmp_path uniquement).
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.assets import ASSETS, get_all_assets, get_asset, is_supported
from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile as get_tf_profile
from core.models.slot_config import SlotConfig
from core.slot_registry import ALL_SLOTS, DEMO_SLOTS, PAPER_SLOTS
from market.okx_instruments import symbol_to_okx_swap_inst_id
from market.okx_market_data import okx_inst_id
from market.subscriptions import MarketType
from storage.sqlite_slot_configs import SqliteSlotConfigRepository
from telegram.config_commands import ConfigCommands
from telegram.menus import TelegramMenus


def _make_cfg(symbol: str = "BTCUSDT") -> SlotConfig:
    return SlotConfig(
        asset_symbol=symbol,
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_tf_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=1000.0,
        risk_type=RiskType.PERCENTAGE,
        risk_max=1.0,
        leverage_max=2,
    )


# 1. Exactement les 5 actifs demandés ; anciens actifs retirés
def test_only_five_assets_supported() -> None:
    symbols = [a.symbol for a in get_all_assets()]
    assert symbols == ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "BNBUSDT"]
    assert len(ASSETS) == 5

    for removed in ("DOGEUSDT", "ADAUSDT", "LINKUSDT", "AVAXUSDT", "SUIUSDT"):
        assert not is_supported(removed)
        with pytest.raises(KeyError):
            get_asset(removed)


# 2. Résolution OKX Spot & SWAP pour les 5 actifs
@pytest.mark.parametrize(
    ("symbol", "expected_spot", "expected_swap"),
    [
        ("BTCUSDT", "BTC-USDT", "BTC-USDT-SWAP"),
        ("ETHUSDT", "ETH-USDT", "ETH-USDT-SWAP"),
        ("SOLUSDT", "SOL-USDT", "SOL-USDT-SWAP"),
        ("XRPUSDT", "XRP-USDT", "XRP-USDT-SWAP"),
        ("BNBUSDT", "BNB-USDT", "BNB-USDT-SWAP"),
    ],
)
def test_okx_spot_and_swap_resolution(symbol: str, expected_spot: str, expected_swap: str) -> None:
    assert okx_inst_id(MarketType.SPOT, symbol) == expected_spot
    assert okx_inst_id(MarketType.FUTURES, symbol) == expected_swap
    assert symbol_to_okx_swap_inst_id(symbol) == expected_swap


# 3. Menus Telegram : 3 DEMO + 3 PAPER exposés (registre interne conservé à 25), 5 actifs
def test_telegram_menus_expose_three_slots_per_env_and_five_assets() -> None:
    assert len(ALL_SLOTS) == 25  # Registre interne conservé

    slots_kb = TelegramMenus.slots_menu()
    slot_callbacks = [btn.callback_data for row in slots_kb.inline_keyboard for btn in row]
    cfg_slot_cbs = [cb for cb in slot_callbacks if cb and cb.startswith("cfg_slot:")]
    assert cfg_slot_cbs == [
        "cfg_slot:demo-01",
        "cfg_slot:demo-02",
        "cfg_slot:demo-03",
        "cfg_slot:paper-01",
        "cfg_slot:paper-02",
        "cfg_slot:paper-03",
    ]
    assert not any("live-" in (cb or "") for cb in slot_callbacks)

    assets_kb = TelegramMenus.assets_choices_menu("demo-01")
    asset_callbacks = [btn.callback_data for row in assets_kb.inline_keyboard for btn in row]
    set_asset_cbs = [cb for cb in asset_callbacks if cb and cb.startswith("cfg_set:demo-01:asset:")]
    assert set_asset_cbs == [
        "cfg_set:demo-01:asset:BTCUSDT",
        "cfg_set:demo-01:asset:ETHUSDT",
        "cfg_set:demo-01:asset:SOLUSDT",
        "cfg_set:demo-01:asset:XRPUSDT",
        "cfg_set:demo-01:asset:BNBUSDT",
    ]


# 4 & 7. 3 slots avec 3 actifs différents + persistance/restauration SQLite après redémarrage
@pytest.mark.asyncio
async def test_three_slots_different_assets_persisted_and_restored(tmp_path: Path) -> None:
    db_path = str(tmp_path / "slot_configs_assets.db")
    repo1 = SqliteSlotConfigRepository(sqlite_path=db_path)
    await repo1.initialize()

    assignments = [
        (DEMO_SLOTS[0], "BTCUSDT"),
        (DEMO_SLOTS[1], "ETHUSDT"),
        (DEMO_SLOTS[2], "SOLUSDT"),
    ]
    for slot, sym in assignments:
        await repo1.save(slot=slot, config=_make_cfg(sym))
    await repo1.close()

    repo2 = SqliteSlotConfigRepository(sqlite_path=db_path)
    await repo2.initialize()
    for slot, expected_sym in assignments:
        loaded = await repo2.get(slot=slot)
        assert loaded is not None
        assert loaded.asset_symbol == expected_sym
    await repo2.close()


# 5. Paper Trading : autoriser BTCUSDT dans les 3 slots simultanément via Telegram
@pytest.mark.asyncio
async def test_paper_allows_same_asset_btc_in_three_slots(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("telegram.config_commands.is_authorized", lambda _uid: True)
    repo = SqliteSlotConfigRepository(sqlite_path=str(tmp_path / "paper_btc.db"))
    await repo.initialize()
    cmds = ConfigCommands(repository=repo)

    for slot in PAPER_SLOTS[:3]:
        await repo.save(slot=slot, config=_make_cfg("ETHUSDT"))

    for slot in PAPER_SLOTS[:3]:
        edited: list[str] = []
        query = SimpleNamespace(
            data=f"cfg_set:{slot.slot_id}:asset:BTCUSDT",
            answer=AsyncMock(),
            edit_message_text=AsyncMock(side_effect=lambda **kw: edited.append(kw.get("text", ""))),
        )
        update = SimpleNamespace(callback_query=query, effective_user=SimpleNamespace(id=99))
        await cmds.handle_callback(update, None)  # type: ignore[arg-type]
        assert f"99:{slot.slot_id}" in cmds._drafts
        assert cmds._drafts[f"99:{slot.slot_id}"].asset_symbol == "BTCUSDT"
        assert "refusé" not in edited[-1].lower()

    await repo.close()


# 6. OKX Demo : refuser le même instrument simultanément dans plusieurs slots DEMO
@pytest.mark.asyncio
async def test_demo_rejects_duplicate_asset_via_telegram(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("telegram.config_commands.is_authorized", lambda _uid: True)
    repo = SqliteSlotConfigRepository(sqlite_path=str(tmp_path / "demo_dup.db"))
    await repo.initialize()
    cmds = ConfigCommands(repository=repo)

    await repo.save(slot=DEMO_SLOTS[0], config=_make_cfg("BTCUSDT"))
    await repo.save(slot=DEMO_SLOTS[1], config=_make_cfg("ETHUSDT"))

    edited: list[str] = []
    query = SimpleNamespace(
        data="cfg_set:demo-02:asset:BTCUSDT",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(side_effect=lambda **kw: edited.append(kw.get("text", ""))),
    )
    update = SimpleNamespace(callback_query=query, effective_user=SimpleNamespace(id=99))
    await cmds.handle_callback(update, None)  # type: ignore[arg-type]

    assert "99:demo-02" not in cmds._drafts
    assert len(edited) == 1
    assert "demo-01" in edited[0]
    assert "BTC-USDT-SWAP" in edited[0]
    assert "refusé" in edited[0].lower()

    await repo.close()
