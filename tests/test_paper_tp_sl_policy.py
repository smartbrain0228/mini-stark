"""
tests/test_paper_tp_sl_policy.py

Tests d'intégration Paper Trading avec `TpSlPolicyEvaluator` (Étape 3).
Toutes les bases SQLite sont créées exclusivement dans `tmp_path`.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
import sqlite3

import pytest

from market.candles import Candle
from paper.execution_engine import PaperExecutionEngine
from paper.models import ExitReason, VirtualBalance, VirtualPositionStatus
from paper.repository import InMemoryPaperRepository
from paper.sqlite_repository import SqlitePaperRepository
from risk_management.tp_sl_policy import TpSlMode, TpSlPolicySnapshot
from strategy.models import TradePlan, TradeSide


def _candle(t: int, o: float, h: float, l: float, c: float, v: float = 100.0) -> Candle:
    return Candle(time=t, open=o, high=h, low=l, close=c, volume=v)


def _plan(side: TradeSide, entry: str, sl: str, tp: str) -> TradePlan:
    return TradePlan(
        side=side,
        entry_price=float(entry),
        stop_loss=float(sl),
        take_profit=float(tp),
        risk_per_unit=abs(float(entry) - float(sl)),
        reward_per_unit=abs(float(tp) - float(entry)),
        reward_risk_ratio=abs(float(tp) - float(entry)) / abs(float(entry) - float(sl)),
    )


def _buy_trailing_candles(base_time: int = 1000) -> list[Candle]:
    raw = [
        (100.0, 102.0, 99.0, 101.0),
        (101.0, 104.0, 100.5, 103.5),
        (103.5, 106.0, 102.0, 105.0),
        (105.0, 105.5, 103.0, 104.0),
        (104.0, 104.5, 101.5, 102.5),  # pivot low = 101.5 (> 100.0)
        (102.5, 106.5, 102.0, 106.0),
        (106.0, 109.0, 105.0, 108.0),
        (108.0, 110.0, 106.5, 109.0),
    ]
    return [_candle(base_time + i * 60, *vals) for i, vals in enumerate(raw)]


def _buy_dynamic_tp_candles(base_time: int = 1000) -> list[Candle]:
    raw = [
        (100.0, 105.0, 99.0, 104.0),
        (104.0, 110.0, 103.0, 109.0),
        (109.0, 118.0, 108.0, 115.0),  # pivot high = 118.0 (> 110.0)
        (115.0, 116.0, 105.0, 107.0),
        (107.0, 109.0, 104.0, 106.0),
        (106.0, 109.5, 105.0, 108.0),
    ]
    return [_candle(base_time + i * 60, *vals) for i, vals in enumerate(raw)]


async def _open_position(
    engine: PaperExecutionEngine,
    *,
    side: TradeSide,
    entry: str = "100",
    sl: str = "95",
    tp: str = "120",
    policy: TpSlPolicySnapshot | None = None,
    slot_id: str = "paper-slot-1",
    fill_time: int = 100,
):
    await engine.submit_signal(
        slot_id=slot_id,
        symbol="BTCUSDT",
        strategy="strategy_1",
        trade_plan=_plan(side, entry, sl, tp),
        quantity=Decimal("1"),
        leverage=2,
        source_candle_time=fill_time - 60,
        tp_sl_policy=policy,
    )
    fill_c = _candle(fill_time, float(entry), float(entry) + 0.5, float(entry) - 0.5, float(entry))
    await engine.process_candle(fill_c, symbol="BTCUSDT")


# 1. FIXED BUY et SELL
@pytest.mark.asyncio
async def test_paper_fixed_buy_and_sell_no_dynamic_updates() -> None:
    repo = InMemoryPaperRepository(balance=VirtualBalance(Decimal("10000")))
    engine = PaperExecutionEngine(repository=repo)

    await _open_position(
        engine, side=TradeSide.BUY, entry="100", sl="95", tp="120",
        policy=TpSlPolicySnapshot.fixed(), slot_id="slot-buy", fill_time=100,
    )
    await _open_position(
        engine, side=TradeSide.SELL, entry="100", sl="105", tp="80",
        policy=TpSlPolicySnapshot.fixed(), slot_id="slot-sell", fill_time=100,
    )

    # +1R BUY (close=105)
    await engine.process_candle(_candle(160, 100, 106, 100, 105), symbol="BTCUSDT", slot_ids={"slot-buy"})
    # +1R SELL (close=95)
    await engine.process_candle(_candle(160, 100, 100, 94, 95), symbol="BTCUSDT", slot_ids={"slot-sell"})

    buy_pos = next(p for p in repo.open_positions("BTCUSDT") if p.slot_id == "slot-buy")
    sell_pos = next(p for p in repo.open_positions("BTCUSDT") if p.slot_id == "slot-sell")
    assert buy_pos.stop_loss == Decimal("95")
    assert buy_pos.take_profit == Decimal("120")
    assert buy_pos.is_be_reached is False
    assert sell_pos.stop_loss == Decimal("105")
    assert sell_pos.take_profit == Decimal("80")
    assert sell_pos.is_be_reached is False


# 2. DYNAMIC BUY et SELL : Break-Even à +1R
@pytest.mark.asyncio
async def test_paper_dynamic_buy_and_sell_break_even() -> None:
    repo = InMemoryPaperRepository(balance=VirtualBalance(Decimal("10000")))
    engine = PaperExecutionEngine(repository=repo)
    policy = TpSlPolicySnapshot.dynamic(enable_break_even=True, enable_trailing_stop=False, enable_dynamic_tp=False)

    await _open_position(engine, side=TradeSide.BUY, entry="100", sl="95", tp="120", policy=policy, slot_id="b", fill_time=100)
    await _open_position(engine, side=TradeSide.SELL, entry="100", sl="105", tp="80", policy=policy, slot_id="s", fill_time=100)

    await engine.process_candle(_candle(160, 100, 106, 100, 105), symbol="BTCUSDT", slot_ids={"b"})
    await engine.process_candle(_candle(160, 100, 100, 94, 95), symbol="BTCUSDT", slot_ids={"s"})

    buy_pos = next(p for p in repo.open_positions("BTCUSDT") if p.slot_id == "b")
    sell_pos = next(p for p in repo.open_positions("BTCUSDT") if p.slot_id == "s")
    assert buy_pos.stop_loss == Decimal("100")
    assert buy_pos.is_be_reached is True
    assert sell_pos.stop_loss == Decimal("100")
    assert sell_pos.is_be_reached is True


# 3. Trailing Stop activé / désactivé + non-recul du SL
@pytest.mark.asyncio
async def test_paper_trailing_stop_toggle_and_monotonic() -> None:
    repo = InMemoryPaperRepository(balance=VirtualBalance(Decimal("10000")))
    engine = PaperExecutionEngine(repository=repo)
    hist = _buy_trailing_candles(base_time=200)

    dyn_trail = TpSlPolicySnapshot.dynamic(
        enable_break_even=True, enable_trailing_stop=True, enable_dynamic_tp=False,
        low_volatility_threshold=Decimal("0"),
    )
    dyn_no_trail = TpSlPolicySnapshot.dynamic(
        enable_break_even=True, enable_trailing_stop=False, enable_dynamic_tp=False,
    )

    await _open_position(engine, side=TradeSide.BUY, entry="100", sl="95", tp="120", policy=dyn_trail, slot_id="trail", fill_time=100)
    await _open_position(engine, side=TradeSide.BUY, entry="100", sl="95", tp="120", policy=dyn_no_trail, slot_id="notrail", fill_time=100)

    await engine.process_candle(hist[-1], symbol="BTCUSDT", history_candles=hist)

    pos_trail = next(p for p in repo.open_positions("BTCUSDT") if p.slot_id == "trail")
    pos_notrail = next(p for p in repo.open_positions("BTCUSDT") if p.slot_id == "notrail")
    assert pos_trail.stop_loss == Decimal("101.5")
    assert pos_trail.last_swing_sl == Decimal("101.5")
    assert pos_notrail.stop_loss == Decimal("100")
    assert pos_notrail.last_swing_sl is None

    # Nouvelle bougie avec même historique => SL ne recule jamais et reste à 101.5
    next_c = _candle(hist[-1].time + 60, 108.0, 109.5, 106.0, 108.5)
    await engine.process_candle(next_c, symbol="BTCUSDT", history_candles=hist + [next_c])
    assert pos_trail.stop_loss == Decimal("101.5")


# 4. Trailing sans Break-Even interdit (D2)
def test_paper_trailing_without_break_even_rejected() -> None:
    with pytest.raises(ValueError, match="Break-Even"):
        TpSlPolicySnapshot(
            mode=TpSlMode.DYNAMIC,
            enable_break_even=False,
            enable_trailing_stop=True,
        )


# 5. Dynamic TP activé / désactivé (défaut D1) + non-recul du TP
@pytest.mark.asyncio
async def test_paper_dynamic_tp_enabled_disabled_and_monotonic() -> None:
    repo = InMemoryPaperRepository(balance=VirtualBalance(Decimal("10000")))
    engine = PaperExecutionEngine(repository=repo)
    hist = _buy_dynamic_tp_candles(base_time=200)

    dyn_tp_on = TpSlPolicySnapshot.dynamic(enable_break_even=True, enable_trailing_stop=False, enable_dynamic_tp=True)
    dyn_tp_off = TpSlPolicySnapshot.dynamic()  # enable_dynamic_tp=False par défaut
    assert dyn_tp_off.enable_dynamic_tp is False

    await _open_position(engine, side=TradeSide.BUY, entry="100", sl="95", tp="110", policy=dyn_tp_on, slot_id="tp-on", fill_time=100)
    await _open_position(engine, side=TradeSide.BUY, entry="100", sl="95", tp="110", policy=dyn_tp_off, slot_id="tp-off", fill_time=100)

    await engine.process_candle(hist[-1], symbol="BTCUSDT", history_candles=hist)

    pos_on = next(p for p in repo.open_positions("BTCUSDT") if p.slot_id == "tp-on")
    pos_off = next(p for p in repo.open_positions("BTCUSDT") if p.slot_id == "tp-off")
    assert Decimal("110") < pos_on.take_profit <= Decimal("118")
    assert pos_off.take_profit == Decimal("110")

    # Réévaluation avec TP déjà élevé : jamais de recul
    saved_tp = pos_on.take_profit
    next_c = _candle(hist[-1].time + 60, 107.0, 108.0, 106.0, 107.0)
    await engine.process_candle(next_c, symbol="BTCUSDT", history_candles=hist + [next_c])
    assert pos_on.take_profit >= saved_tp


# 6. SL et TP touchés simultanément : STOP_LOSS prioritaire + protection double clôture
@pytest.mark.asyncio
async def test_paper_same_candle_sl_priority_and_no_double_close() -> None:
    repo = InMemoryPaperRepository(balance=VirtualBalance(Decimal("10000")))
    engine = PaperExecutionEngine(repository=repo)
    await _open_position(
        engine, side=TradeSide.BUY, entry="100", sl="95", tp="115",
        policy=TpSlPolicySnapshot.dynamic(), slot_id="sl-prio", fill_time=100,
    )

    whipsaw = _candle(160, 100.0, 120.0, 80.0, 100.0)
    closed_first = await engine.process_candle(whipsaw, symbol="BTCUSDT")
    closed_second = await engine.process_candle(whipsaw, symbol="BTCUSDT")

    assert closed_first == ["sl-prio"]
    assert closed_second == []
    closed_pos = repo.closed_positions("sl-prio")[0]
    assert closed_pos.status == VirtualPositionStatus.CLOSED
    assert closed_pos.exit_reason == ExitReason.STOP_LOSS
    assert closed_pos.exit_price == Decimal("95")

    # Double appel explicite à close_position() doit retourner False
    assert await engine.close_position(position=closed_pos, exit_price=Decimal("95"), reason=ExitReason.STOP_LOSS) is False


# 7. Persistance SQLite & restauration après redémarrage (v4)
@pytest.mark.asyncio
async def test_paper_sqlite_persistence_and_restart_restoration(tmp_path: Path) -> None:
    db_path = str(tmp_path / "paper_tp_sl.db")
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True, enable_trailing_stop=True, enable_dynamic_tp=True,
        low_volatility_threshold=Decimal("0"),
    )
    hist = _buy_trailing_candles(base_time=200)

    repo1 = SqlitePaperRepository(balance=VirtualBalance(Decimal("10000")), sqlite_path=db_path)
    await repo1.initialize()
    engine1 = PaperExecutionEngine(repository=repo1)
    await _open_position(engine1, side=TradeSide.BUY, entry="100", sl="95", tp="120", policy=policy, slot_id="persist-1", fill_time=100)
    await engine1.process_candle(hist[-1], symbol="BTCUSDT", history_candles=hist)
    await repo1.close()

    # Redémarrage sur la même base
    repo2 = SqlitePaperRepository(balance=VirtualBalance(Decimal("10000")), sqlite_path=db_path)
    await repo2.initialize()
    restored = repo2.open_positions("BTCUSDT")[0]
    assert restored.stop_loss == Decimal("101.5")
    assert restored.last_swing_sl == Decimal("101.5")
    assert restored.is_be_reached is True
    assert restored.initial_take_profit == Decimal("120")
    assert TpSlPolicySnapshot.from_json(restored.tp_sl_policy_json) == policy
    await repo2.close()


# 8. Migration additive v3 -> v4 & fallback FIXED si tp_sl_policy_json IS NULL (D4)
@pytest.mark.asyncio
async def test_paper_sqlite_v3_to_v4_migration_and_null_fallback(tmp_path: Path) -> None:
    db_path = tmp_path / "paper_legacy_v3.db"
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE paper_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
        INSERT INTO paper_meta VALUES ('schema_version', '3', '2026-01-01T00:00:00+00:00');
        CREATE TABLE paper_balances (
            account_id TEXT PRIMARY KEY, initial_balance TEXT NOT NULL,
            reserved_margin TEXT NOT NULL, realized_pnl TEXT NOT NULL,
            fees TEXT NOT NULL, version INTEGER NOT NULL, updated_at TEXT NOT NULL
        );
        INSERT INTO paper_balances VALUES ('paper-main', '10000', '50', '0', '0', 1, '2026-01-01T00:00:00+00:00');
        CREATE TABLE paper_orders (
            id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE, slot_id TEXT NOT NULL,
            symbol TEXT NOT NULL, side TEXT NOT NULL, requested_price TEXT NOT NULL,
            quantity TEXT NOT NULL, leverage INTEGER NOT NULL, reserved_margin TEXT NOT NULL,
            source_candle_time INTEGER NOT NULL, stop_loss TEXT NOT NULL, take_profit TEXT NOT NULL,
            strategy TEXT NOT NULL, exchange TEXT NOT NULL, market_type TEXT NOT NULL,
            risk_reward TEXT NULL, signal_id TEXT NULL, order_type TEXT NOT NULL,
            filled_price TEXT NULL, status TEXT NOT NULL, created_at TEXT NOT NULL,
            filled_at TEXT NULL, cancelled_at TEXT NULL, expires_at TEXT NULL,
            last_processed_candle_time INTEGER NULL
        );
        INSERT INTO paper_orders VALUES (
            'ord-1', 'key-1', 'legacy-slot', 'BTCUSDT', 'BUY', '100', '1', 2, '50',
            40, '95', '120', 'strategy_1', 'PAPER', 'FUTURES', '4', NULL, 'LIMIT',
            '100', 'FILLED', '2026-01-01T00:00:00+00:00', '2026-01-01T00:01:00+00:00', NULL, NULL, 100
        );
        CREATE TABLE paper_positions (
            id TEXT PRIMARY KEY, trade_id TEXT NOT NULL UNIQUE, order_id TEXT NOT NULL UNIQUE,
            slot_id TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL,
            entry_price TEXT NOT NULL, quantity TEXT NOT NULL, leverage INTEGER NOT NULL,
            margin TEXT NOT NULL, initial_stop_loss TEXT NOT NULL, stop_loss TEXT NOT NULL,
            take_profit TEXT NOT NULL, entry_fee TEXT NOT NULL, exit_fee TEXT NOT NULL,
            fees TEXT NOT NULL, opening_candle_time INTEGER NOT NULL, strategy TEXT NOT NULL,
            exchange TEXT NOT NULL, market_type TEXT NOT NULL, risk_reward TEXT NULL,
            opened_at TEXT NOT NULL, closed_at TEXT NULL, exit_price TEXT NULL,
            exit_reason TEXT NULL, gross_pnl TEXT NULL, realized_pnl TEXT NULL,
            status TEXT NOT NULL, last_processed_candle_time INTEGER NULL
        );
        INSERT INTO paper_positions VALUES (
            'pos-1', 'ord-1', 'ord-1', 'legacy-slot', 'BTCUSDT', 'BUY',
            '100', '1', 2, '50', '95', '95', '120', '0', '0', '0', 100, 'strategy_1',
            'PAPER', 'FUTURES', '4', '2026-01-01T00:01:00+00:00', NULL, NULL,
            NULL, NULL, NULL, 'OPEN', 100
        );
        CREATE TABLE paper_trade_journal (
            id INTEGER PRIMARY KEY AUTOINCREMENT, trade_id TEXT NOT NULL UNIQUE,
            slot_id TEXT NOT NULL, strategy TEXT NOT NULL, exchange TEXT NOT NULL,
            market_type TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL,
            entry_price TEXT NOT NULL, exit_price TEXT NOT NULL, quantity TEXT NOT NULL,
            initial_stop_loss TEXT NOT NULL, final_stop_loss TEXT NOT NULL,
            take_profit TEXT NOT NULL, entry_fee TEXT NOT NULL, exit_fee TEXT NOT NULL,
            total_fees TEXT NOT NULL, gross_pnl TEXT NOT NULL, net_pnl TEXT NOT NULL,
            risk_reward TEXT NULL, leverage INTEGER NULL, opened_at TEXT NOT NULL,
            closed_at TEXT NOT NULL, trade_duration_sec REAL NOT NULL,
            exit_reason TEXT NOT NULL, result TEXT NOT NULL,
            synced_to_supabase INTEGER NOT NULL DEFAULT 0, synced_at TEXT NULL
        );
        """
    )
    conn.commit()
    conn.close()

    repo = SqlitePaperRepository(balance=VirtualBalance(Decimal("10000")), sqlite_path=str(db_path))
    await repo.initialize()
    legacy_pos = repo.open_positions("BTCUSDT")[0]
    assert legacy_pos.tp_sl_policy_json is None
    assert legacy_pos.is_be_reached is False

    # Même à +1R, une position legacy sans snapshot reste STRICTEMENT FIXED (D4)
    engine = PaperExecutionEngine(repository=repo)
    await engine.process_candle(_candle(160, 100, 106, 100, 105), symbol="BTCUSDT")
    assert legacy_pos.stop_loss == Decimal("95")
    assert legacy_pos.is_be_reached is False
    await repo.close()
