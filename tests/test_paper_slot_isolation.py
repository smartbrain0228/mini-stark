"""
tests/test_paper_slot_isolation.py

Tests hors ligne (tmp_path uniquement, bases data/*.db intactes) :
- SlotConfig.paper_initial_capital + migration additive v2 -> v3 de slot_configs.db.
- Isolation stricte des 3 comptes Paper (paper:paper-01/02/03) tous sur BTCUSDT.
- Préservation intégrale du compte historique paper-main (aucune répartition automatique).
- Restauration après redémarrage SQLite et vérification des invariants par compte.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import sqlite3

import pytest

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile as get_tf_profile
from core.models.slot_config import SlotConfig
from core.slot_registry import PAPER_SLOTS
from market.candles import Candle
from paper.execution_engine import PaperExecutionEngine
from paper.models import ExitReason, VirtualBalance
from paper.sqlite_repository import SqlitePaperRepository
from storage.sqlite_slot_configs import SqliteSlotConfigRepository
from strategy.models import TradePlan, TradeSide


def _candle(t: int, o: float, h: float, l: float, c: float) -> Candle:
    return Candle(time=t, open=o, high=h, low=l, close=c, volume=100.0)


def _plan(entry: float = 100.0, sl: float = 95.0, tp: float = 115.0) -> TradePlan:
    return TradePlan(
        side=TradeSide.BUY,
        entry_price=entry,
        stop_loss=sl,
        take_profit=tp,
        risk_per_unit=entry - sl,
        reward_per_unit=tp - entry,
        reward_risk_ratio=(tp - entry) / (entry - sl),
    )


def _make_cfg(**kwargs) -> SlotConfig:
    defaults = dict(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_tf_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=200.0,
        risk_type=RiskType.PERCENTAGE,
        risk_max=1.0,
        leverage_max=7,
    )
    defaults.update(kwargs)
    return SlotConfig(**defaults)


# 1. Validation SlotConfig.paper_initial_capital
def test_slot_config_paper_initial_capital_validation() -> None:
    cfg = _make_cfg(paper_initial_capital=1000.0)
    assert cfg.paper_initial_capital == 1000.0

    with pytest.raises(ValueError, match="strictement positif"):
        _make_cfg(paper_initial_capital=0.0)

    with pytest.raises(ValueError, match="strictement positif"):
        _make_cfg(paper_initial_capital=-50.0)

    with pytest.raises(TypeError, match="numérique"):
        _make_cfg(paper_initial_capital=True)  # type: ignore[arg-type]


# 2. Migration additive v2 -> v3 de slot_configs.db (tmp_path uniquement)
@pytest.mark.asyncio
async def test_slot_configs_v2_to_v3_adds_paper_initial_capital(tmp_path: Path) -> None:
    db_path = tmp_path / "slot_configs_v2.db"
    slot = PAPER_SLOTS[0]
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE slot_config_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
        INSERT INTO slot_config_meta VALUES ('schema_version', '2', '2026-01-01T00:00:00+00:00');
        CREATE TABLE slot_configs (
            slot_id TEXT PRIMARY KEY, asset_symbol TEXT NOT NULL, strategy_code TEXT NOT NULL,
            strategy_timeframe_profile_id INTEGER NULL, timeframe_roles_json TEXT NULL,
            execution_mode TEXT NOT NULL, capital_max TEXT NOT NULL, risk_type TEXT NOT NULL,
            risk_max TEXT NOT NULL, leverage_max INTEGER NOT NULL, max_positions INTEGER NOT NULL,
            max_trades INTEGER NULL, dynamic_stop_loss_enabled INTEGER NOT NULL,
            stop_loss_monitor_timeframe TEXT NULL, dynamic_take_profit_enabled INTEGER NOT NULL,
            take_profit_monitor_timeframe TEXT NULL, tp_sl_mode TEXT NOT NULL DEFAULT 'FIXED',
            break_even_enabled INTEGER NOT NULL DEFAULT 0, trailing_stop_enabled INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL, updated_at TEXT NOT NULL
        );
        """
    )
    conn.execute(
        """
        INSERT INTO slot_configs VALUES (
            ?, 'BTCUSDT', 'strategy_1', 1, NULL, 'auto', '200', 'percentage', '1', 7, 1, NULL,
            0, NULL, 0, NULL, 'FIXED', 0, 0, '2026-01-01T00:00:00+00:00', '2026-01-01T00:00:00+00:00'
        )
        """,
        (slot.slot_id,),
    )
    conn.commit()
    conn.close()

    repo = SqliteSlotConfigRepository(sqlite_path=str(db_path))
    await repo.initialize()
    legacy = await repo.get(slot=slot)
    assert legacy is not None
    assert legacy.paper_initial_capital is None

    await repo.save(slot=slot, config=_make_cfg(paper_initial_capital=1500.0))
    await repo.close()

    repo2 = SqliteSlotConfigRepository(sqlite_path=str(db_path))
    await repo2.initialize()
    reloaded = await repo2.get(slot=slot)
    assert reloaded is not None
    assert reloaded.paper_initial_capital == 1500.0
    assert reloaded.capital_max == 200.0
    assert reloaded.leverage_max == 7
    await repo2.close()


# 3 & 4. Isolation stricte de 3 comptes Paper (BTCUSDT) + paper-main intact + redémarrage
@pytest.mark.asyncio
async def test_three_paper_slots_strictly_isolated_and_paper_main_preserved(tmp_path: Path) -> None:
    db_path = str(tmp_path / "paper_isolated.db")
    repo1 = SqlitePaperRepository(
        balance=VirtualBalance(Decimal("9999"), account_id="paper-main"),
        sqlite_path=db_path,
    )
    await repo1.initialize()

    # Initialisation explicite et indépendante des 3 comptes (sans répartir paper-main)
    await repo1.configure_slot_balance_async("paper-01", Decimal("1000"))
    await repo1.configure_slot_balance_async("paper-02", Decimal("500"))
    await repo1.configure_slot_balance_async("paper-03", Decimal("2000"))

    engine = PaperExecutionEngine(repository=repo1)

    # Les 3 slots ouvrent chacun une position BTCUSDT indépendante
    await engine.submit_signal(
        slot_id="paper-01", symbol="BTCUSDT", strategy="strategy_1",
        trade_plan=_plan(100, 95, 115), quantity=Decimal("1"), leverage=2, source_candle_time=60,
    )
    await engine.process_candle(_candle(100, 100, 101, 99, 100), symbol="BTCUSDT")

    # paper-01 a réservé 50 USDT de marge + 0.1 USDT de frais ; les autres comptes sont 100% intacts !
    assert repo1.balance("paper-01").reserved_margin == Decimal("50")
    assert repo1.balance("paper-01").fees == Decimal("0.100")
    assert repo1.balance("paper-02").reserved_margin == Decimal("0")
    assert repo1.balance("paper-02").available_balance == Decimal("500")
    assert repo1.balance("paper-03").reserved_margin == Decimal("0")
    assert repo1.balance("paper-03").available_balance == Decimal("2000")
    # Compte historique paper-main strictement intact !
    assert repo1.balance().account_id == "paper-main"
    assert repo1.balance().available_balance == Decimal("9999")
    assert repo1.balance().reserved_margin == Decimal("0")

    # Redémarrage sur la même base SQLite
    await repo1.close()
    repo2 = SqlitePaperRepository(
        balance=VirtualBalance(Decimal("9999"), account_id="paper-main"),
        sqlite_path=db_path,
    )
    await repo2.initialize()
    assert repo2.balance("paper-01").reserved_margin == Decimal("50")
    assert repo2.balance("paper-02").available_balance == Decimal("500")
    assert repo2.balance("paper-03").available_balance == Decimal("2000")
    assert repo2.balance().available_balance == Decimal("9999")

    # Clôture paper-01 en TAKE_PROFIT (115) -> impacte UNIQUEMENT paper-01
    engine2 = PaperExecutionEngine(repository=repo2)
    closed = await engine2.process_candle(_candle(160, 100, 116, 100, 114), symbol="BTCUSDT")
    assert closed == ["paper-01"]
    assert repo2.balance("paper-01").reserved_margin == Decimal("0")
    assert repo2.balance("paper-01").realized_pnl == Decimal("15")
    assert repo2.balance("paper-02").realized_pnl == Decimal("0")
    assert repo2.balance("paper-03").realized_pnl == Decimal("0")
    assert repo2.balance().realized_pnl == Decimal("0")
    await repo2.close()
