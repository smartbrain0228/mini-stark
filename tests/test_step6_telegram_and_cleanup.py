"""
tests/test_step6_telegram_and_cleanup.py

Suite complète de tests hors-ligne pour l'Étape 6 (Nettoyage final des composants obsolètes).
Couvre strictement les 14 points exigés :
1. Absence des imports Supabase dans tout le projet.
2. Absence des références runtime à `storage.exchange_outbox`.
3. Absence des références runtime à `storage.slot_configs`.
4. Absence des références runtime à `paper.journal_sync`.
5. Absence des références/configurations Bybit actives.
6. Absence d'`OrderManager` (`execution/order_manager.py` supprimé, aucun import).
7. Présence et fonctionnement de `Strategy_1` et `Strategy_2`.
8. Conservation du placeholder vide `strategy/strategies/strategy_3.py`.
9. Absence de `Strategy_4` et `Strategy_5`.
10. Instanciation Telegram hors ligne (`DashboardManager`, `CommandManager`, `ConfigCommands`, etc.).
11. Enregistrement des 31 commandes Telegram.
12. `/health` avec contrôle SQLite local en lecture seule (`OK` si 3 bases présentes, `Indisponible` si absente).
13. Calcul PnL avec `net_pnl` prioritaire et fallback `pnl` dans `/trades` et `/winrate`.
14. Démarrage et arrêt hors ligne de `main.py` sur bases temporaires isolées.

ZÉRO ÉCRITURE DANS `data/*.db`. ZÉRO RÉSEAU OKX. ZÉRO LIVE.
"""

from __future__ import annotations

import ast
import asyncio
from decimal import Decimal
import importlib
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from config.capital_profiles import get_profile as get_capital_profile
from config.leverage_profiles import get_profile as get_leverage_profile
from config.risk_profiles import get_profile as get_risk_profile
import config.settings as settings_mod
from config.strategies import STRATEGIES, get_all_strategies, get_strategy
from config.timeframe_profiles import get_profile as get_timeframe_profile
from core.slot_registry import get_slot
from strategy.models import Trade, TradeSide, TradeStatus
from strategy.strategy_engine import StrategyEngine
from telegram.commands import CommandManager
from telegram.dashboard_manager import DashboardManager
from telegram.statistics_commands import StatisticsCommands

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _iter_app_py_files() -> list[Path]:
    return sorted(
        p
        for p in PROJECT_ROOT.rglob("*.py")
        if ".git" not in p.parts
        and ".venv" not in p.parts
        and "__pycache__" not in p.parts
        and "tests" not in p.parts
    )


def _all_imports(py_path: Path) -> set[str]:
    tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if node.level > 0:
                rel_pkg = py_path.relative_to(PROJECT_ROOT).parts[:-1]
                up = node.level - 1
                base = ".".join(rel_pkg[: len(rel_pkg) - up])
                full = f"{base}.{mod}" if (base and mod) else (base or mod)
                found.add(full)
            else:
                found.add(mod)
    return found


def _make_fake_update() -> tuple[SimpleNamespace, list[str]]:
    replies: list[str] = []

    async def _reply_text(text: str, **kwargs):
        replies.append(text)

    update = SimpleNamespace(
        message=SimpleNamespace(reply_text=_reply_text),
        callback_query=None,
    )
    return update, replies


def _make_closed_demo_trade(
    *,
    symbol: str = "BTCUSDT",
    net_pnl: Decimal | None = None,
    pnl: Decimal | None = None,
) -> Trade:
    return Trade(
        symbol=symbol,
        strategy=get_strategy("strategy_1"),
        timeframe_profile=get_timeframe_profile(6),
        side=TradeSide.BUY,
        status=TradeStatus.CLOSED,
        entry_price=Decimal("95000"),
        quantity=Decimal("0.01"),
        initial_stop_loss=Decimal("94500"),
        stop_loss=Decimal("94500"),
        take_profit=Decimal("96000"),
        capital_profile=get_capital_profile(7),
        risk_profile=get_risk_profile(3),
        leverage_profile=get_leverage_profile(4),
        slot=get_slot("demo-01"),
        exit_price=Decimal("96000"),
        net_pnl=net_pnl,
        pnl=pnl,
    )


# ==============================================================================
# 1–6. Suppression complète Supabase / Outbox / SlotConfigs / JournalSync / Bybit / OrderManager
# ==============================================================================


def test_step6_01_to_04_no_obsolete_supabase_files_or_imports() -> None:
    deleted_files = (
        "storage/supabase.py",
        "storage/exchange_outbox.py",
        "storage/slot_configs.py",
        "paper/journal_sync.py",
        "storage/migrations/lot_d1_5_advanced_market_data.sql",
        "storage/migrations/lot_e5b1_trade_journal.sql",
    )
    for rel in deleted_files:
        assert not (PROJECT_ROOT / rel).exists(), f"Fichier obsolète encore présent : {rel}"

    forbidden_prefixes = (
        "supabase",
        "postgrest",
        "storage.supabase",
        "storage.exchange_outbox",
        "storage.slot_configs",
        "paper.journal_sync",
    )
    for py_file in _iter_app_py_files():
        rel = py_file.relative_to(PROJECT_ROOT).as_posix()
        for imp in _all_imports(py_file):
            for pref in forbidden_prefixes:
                assert imp != pref and not imp.startswith(f"{pref}."), (
                    f"Import obsolète '{imp}' détecté dans {rel}"
                )

    import paper

    assert not hasattr(paper, "PaperJournalSyncWorker")


def test_step6_05_no_active_bybit_config() -> None:
    assert settings_mod.SUPPORTED_EXECUTION_EXCHANGES == ("OKX",)
    assert settings_mod.resolve_execution_exchange("OKX") == "OKX"
    with pytest.raises(ValueError):
        settings_mod.resolve_execution_exchange("BYBIT")

    assert settings_mod.resolve_market_data_provider("OKX_PYTHON") == "OKX_PYTHON"
    with pytest.raises(ValueError):
        settings_mod.resolve_market_data_provider("BYBIT_PYTHON")

    for removed_attr in (
        "BYBIT_DEMO_API_KEY",
        "BYBIT_DEMO_API_SECRET",
        "BYBIT_LIVE_API_KEY",
        "BYBIT_LIVE_API_SECRET",
        "SUPABASE_URL",
        "SUPABASE_KEY",
        "SUPABASE_SECRET_KEY",
        "SUPABASE_PUBLISHABLE_KEY",
        "DATABASE_URL",
        "ENABLE_PAPER_JOURNAL_SYNC",
        "PAPER_JOURNAL_SYNC_INTERVAL_SEC",
        "PAPER_JOURNAL_SYNC_BATCH_SIZE",
    ):
        assert not hasattr(settings_mod, removed_attr), f"Attribut obsolète encore présent : {removed_attr}"


def test_step6_06_order_manager_removed() -> None:
    assert not (PROJECT_ROOT / "execution/order_manager.py").exists()
    import execution

    assert not hasattr(execution, "OrderManager")
    for py_file in _iter_app_py_files():
        rel = py_file.relative_to(PROJECT_ROOT).as_posix()
        for imp in _all_imports(py_file):
            assert imp != "execution.order_manager", f"Import OrderManager restant dans {rel}"


# ==============================================================================
# 7–9. Stratégies 1, 2 actives ; Strategy 3 placeholder vide ; 4 & 5 supprimées
# ==============================================================================


def test_step6_07_to_09_strategies_configuration_and_placeholder() -> None:
    assert (PROJECT_ROOT / "strategy/strategies/strategy_1.py").is_file()
    assert (PROJECT_ROOT / "strategy/strategies/strategy_2.py").is_file()
    s3_path = PROJECT_ROOT / "strategy/strategies/strategy_3.py"
    assert s3_path.is_file() and s3_path.stat().st_size == 0

    assert not (PROJECT_ROOT / "strategy/strategies/strategy_4.py").exists()
    assert not (PROJECT_ROOT / "strategy/strategies/strategy_5.py").exists()

    codes = [s.code for s in get_all_strategies()]
    assert codes == ["strategy_1", "strategy_2", "strategy_3"]
    assert "strategy_4" not in {s.code for s in STRATEGIES}
    assert "strategy_5" not in {s.code for s in STRATEGIES}
    assert "réservé" in get_strategy("strategy_3").description.lower()

    engine = StrategyEngine()
    with pytest.raises(ValueError, match="not implemented"):
        asyncio.run(engine.evaluate(strategy=get_strategy("strategy_3")))


# ==============================================================================
# 10–13. Telegram hors ligne, commandes, /health SQLite local et PnL Trade
# ==============================================================================


def test_step6_10_11_telegram_offline_instantiation_and_command_registration() -> None:
    fake_app = MagicMock()
    cmd_mgr = CommandManager(application=fake_app)
    cmd_mgr.register()

    registered_cmds = set()
    for call in fake_app.add_handler.call_args_list:
        handler = call.args[0]
        if hasattr(handler, "commands"):
            registered_cmds.update(handler.commands)

    expected_core_cmds = {
        "start", "stop", "restart", "status", "help",
        "positions", "trades", "close", "closeall", "open",
        "config", "slots", "streams", "risk", "leverage",
        "strategy", "assets", "mode", "timeframe",
        "pnl", "winrate", "signals", "today", "week", "month",
        "capital", "logs", "health", "connections", "reload", "version",
    }
    assert expected_core_cmds.issubset(registered_cmds)
    assert len(expected_core_cmds) == 31


@pytest.mark.asyncio
async def test_step6_12_telegram_health_checks_local_sqlite(tmp_path: Path) -> None:
    # Cas 1 : les 3 bases SQLite locales sont accessibles -> OK
    trade_db = tmp_path / "trading_state.db"
    paper_db = tmp_path / "paper_trading.db"
    slots_db = tmp_path / "slot_configs.db"
    for p in (trade_db, paper_db, slots_db):
        c = sqlite3.connect(str(p))
        c.execute("CREATE TABLE IF NOT EXISTS _meta (k TEXT PRIMARY KEY)")
        c.commit()
        c.close()

    dash = DashboardManager()
    dash._trade_repository = SimpleNamespace(sqlite_path=str(trade_db))
    dash._orchestrator = SimpleNamespace(
        _paper_engine=SimpleNamespace(_repository=SimpleNamespace(_sqlite_path=str(paper_db))),
        _slot_config_repo=SimpleNamespace(_sqlite_path=str(slots_db)),
    )

    update_ok, replies_ok = _make_fake_update()
    await dash.show_health(update_ok)
    assert len(replies_ok) == 1
    msg_ok = replies_ok[0]
    assert "SQLite Local : 🟢 En ligne" in msg_ok
    assert "trading_state.db : 🟢 OK" in msg_ok
    assert "paper_trading.db : 🟢 OK" in msg_ok
    assert "slot_configs.db : 🟢 OK" in msg_ok
    assert "Supabase" not in msg_ok
    assert "Bybit" not in msg_ok
    assert "Verrouillé" in msg_ok

    # Cas 2 : une base manque -> Indisponible (ne doit JAMAIS afficher En ligne)
    paper_db.unlink()
    update_ko, replies_ko = _make_fake_update()
    await dash.show_health(update_ko)
    msg_ko = replies_ko[0]
    assert "SQLite Local : 🔴 Indisponible" in msg_ko
    assert "paper_trading.db : 🔴 Indisponible" in msg_ko


@pytest.mark.asyncio
async def test_step6_13_telegram_pnl_uses_net_pnl_and_pnl_fallback() -> None:
    trades = [
        _make_closed_demo_trade(symbol="BTCUSDT", net_pnl=Decimal("25.50"), pnl=Decimal("30.00")),
        _make_closed_demo_trade(symbol="ETHUSDT", net_pnl=None, pnl=Decimal("-10.25")),
    ]

    class _FakeTradeRepo:
        async def all(self):
            return trades

    dash = DashboardManager()
    dash._trade_repository = _FakeTradeRepo()

    # /trades
    upd_t, rep_t = _make_fake_update()
    await dash.show_trades(upd_t, period="today")
    assert len(rep_t) == 1
    assert "+25.50 USDT" in rep_t[0]
    assert "-10.25 USDT" in rep_t[0]

    # /winrate
    stats = StatisticsCommands(dashboard_manager=dash)
    upd_w, rep_w = _make_fake_update()
    await stats.winrate(upd_w, None)  # type: ignore[arg-type]
    assert len(rep_w) == 1
    assert "Total Trades : <b>2</b>" in rep_w[0]
    assert "Gagnants : <b>1</b> | Perdants : <b>1</b>" in rep_w[0]
    assert "Win Rate : <b>50.0%</b>" in rep_w[0]


# ==============================================================================
# 14. Démarrage et arrêt hors ligne de main.py
# ==============================================================================


@pytest.mark.asyncio
async def test_step6_14_offline_main_startup_and_shutdown(tmp_path: Path) -> None:
    main_mod = importlib.import_module("main")
    started_evt = asyncio.Event()

    async def _fake_tg_start(*args, **kwargs) -> None:
        started_evt.set()

    with (
        patch.object(main_mod, "TRADING_ENVIRONMENT", main_mod.TradingEnvironment.PAPER),
        patch.object(main_mod, "ENABLE_LIVE_TRADING", False),
        patch.object(main_mod, "ENABLE_ADVANCED_MARKET_DATA", False),
        patch.object(main_mod, "ENABLE_ADVANCED_PERSISTENCE", False),
        patch.object(main_mod, "TRADING_STATE_SQLITE_PATH", str(tmp_path / "trading_state.db")),
        patch.object(main_mod, "PAPER_SQLITE_PATH", str(tmp_path / "paper_trading.db")),
        patch.object(main_mod, "SLOT_CONFIG_SQLITE_PATH", str(tmp_path / "slot_configs.db")),
        patch.object(main_mod, "ADVANCED_SQLITE_PATH", str(tmp_path / "advanced_market.db")),
        patch.object(main_mod.OkxPythonMarketDataClient, "start", new=AsyncMock()),
        patch.object(main_mod.OkxPythonMarketDataClient, "stop", new=AsyncMock()),
        patch.object(main_mod.OkxPythonMarketDataClient, "sync_ticker_subscriptions", new=AsyncMock()),
        patch.object(main_mod.OkxPythonMarketDataClient, "sync_subscriptions", new=AsyncMock()),
        patch.object(main_mod.TelegramBot, "start", new=AsyncMock(side_effect=_fake_tg_start)),
        patch.object(main_mod.TelegramBot, "stop", new=AsyncMock()),
    ):
        task = asyncio.create_task(main_mod.main())
        await asyncio.wait_for(started_evt.wait(), timeout=10.0)
        await asyncio.sleep(0.05)
        assert not task.done(), f"main() arrêté prématurément: {task.exception()}"
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert (tmp_path / "trading_state.db").is_file()
        assert (tmp_path / "paper_trading.db").is_file()
        assert (tmp_path / "slot_configs.db").is_file()
