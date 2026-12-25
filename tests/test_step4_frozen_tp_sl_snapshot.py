"""
tests/test_step4_frozen_tp_sl_snapshot.py

Tests d'intégration hors ligne de l'Étape 4 :
- Snapshot TP/SL figé par position (`initial_take_profit`, `tp_sl_policy_json`).
- Migration additive v1 -> v2 dans `trading_state.db` (`tmp_path` uniquement).
- Immuabilité du snapshot lors de `update()` et après redémarrage.
- Indépendance vis-à-vis des changements Telegram ultérieurs.
- Deux positions du même slot avec deux politiques distinctes.
- Préservation intégrale des garanties OKX Demo de l'Étape 3.5.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.capital_profiles import get_profile as get_capital_profile
from config.leverage_profiles import get_profile as get_leverage_profile
from config.risk_profiles import RiskProfile, RiskType
from config.strategies import STRATEGIES
from config.trading_mode import TradingEnvironment
from core.slot_registry import get_slot
from core.startup import resync_open_positions
from execution.exchange_interface import (
    ExchangeConditionalMutationOutcome,
    ExchangeConditionalOrderSnapshot,
    ExchangePositionSnapshot,
)
from execution.position_manager import PositionManager
from execution.trade_manager import TradeManager
from risk_management.tp_sl_policy import TpSlPolicySnapshot
from storage.trades import TradeRepository
from strategy.models import Trade, TradeSide, TradeStatus


@dataclass(frozen=True)
class FakeCandle:
    open: float
    high: float
    low: float
    close: float
    volume: float = 100.0
    time: int = 0


def _demo_slot():
    # Utilise un slot DEMO réel enregistré dans le registre.
    from core.slot_registry import ALL_SLOTS

    for s in ALL_SLOTS:
        if s.trading_mode == TradingEnvironment.DEMO:
            return s
    return get_slot(ALL_SLOTS[0].slot_id)


def _make_persisted_candidate_trade(
    *,
    slot=None,
    symbol: str = "BTCUSDT",
    side: TradeSide = TradeSide.BUY,
    sl: str = "95",
    tp: str = "115",
    policy_json: str | None = None,
    uid: str = "uid-step4-1",
) -> Trade:
    return Trade(
        slot=slot or _demo_slot(),
        symbol=symbol,
        strategy=STRATEGIES[0],
        timeframe_profile=None,  # type: ignore[arg-type]
        side=side,
        status=TradeStatus.OPEN,
        entry_price=Decimal("100"),
        quantity=Decimal("1"),
        initial_stop_loss=Decimal(sl),
        stop_loss=Decimal(sl),
        take_profit=Decimal(tp),
        initial_take_profit=Decimal(tp),
        tp_sl_policy_json=policy_json,
        capital_profile=get_capital_profile(1),
        risk_profile=RiskProfile(id=1, type=RiskType.PERCENTAGE, value=1.0, label="1%"),
        leverage_profile=get_leverage_profile(1),
        client_trade_uid=uid,
        created_at=datetime.now(timezone.utc),
    )


def _algo(sl: str = "95", tp: str = "115") -> ExchangeConditionalOrderSnapshot:
    return ExchangeConditionalOrderSnapshot(
        inst_id="BTC-USDT-SWAP",
        algo_id="algo-1",
        algo_cl_ord_id="cl-algo-1",
        ord_type="oco",
        side="sell",
        pos_side="net",
        td_mode="isolated",
        state="live",
        contracts=Decimal("1"),
        base_quantity=Decimal("1"),
        sl_trigger_px=Decimal(sl),
        tp_trigger_px=Decimal(tp),
        reduce_only=True,
    )


def _pos_snap(symbol: str = "BTCUSDT") -> ExchangePositionSnapshot:
    return ExchangePositionSnapshot(
        exchange="OKX",
        environment=TradingEnvironment.DEMO,
        inst_id="BTC-USDT-SWAP",
        symbol=symbol,
        pos_side="net",
        net_side="BUY",
        mgn_mode="isolated",
        contracts=Decimal("1"),
        base_quantity=Decimal("1"),
        entry_price=Decimal("100"),
        mark_price=Decimal("100"),
        liquidation_price=Decimal("50"),
        leverage=Decimal("2"),
        margin=Decimal("50"),
        unrealized_pnl=Decimal("0"),
    )


# 1 & 2. Création, persistance & restauration exacte après redémarrage
@pytest.mark.asyncio
async def test_snapshot_persisted_and_restored_after_restart(tmp_path: Path) -> None:
    db_path = str(tmp_path / "trading_state.db")
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=True,
        enable_dynamic_tp=True,
    )
    repo1 = TradeRepository(sqlite_path=db_path)
    await repo1.initialize()
    trade = _make_persisted_candidate_trade(policy_json=policy.to_json(), uid="uid-persist")
    await repo1.create(trade=trade)
    assert trade.id is not None
    await repo1.close()

    repo2 = TradeRepository(sqlite_path=db_path)
    await repo2.initialize()
    open_trades = await repo2.open_trades()
    assert len(open_trades) == 1
    restored = open_trades[0]
    assert restored.initial_take_profit == Decimal("115")
    assert TpSlPolicySnapshot.from_json(restored.tp_sl_policy_json) == policy
    await repo2.close()


# 3 & 4. Modification Telegram sans effet sur position existante ; nouvelle position prend la nouvelle config
@pytest.mark.asyncio
async def test_telegram_change_does_not_affect_existing_position_only_new() -> None:
    adapter = SimpleNamespace(
        modify_stop_loss=AsyncMock(
            return_value=ExchangeConditionalMutationOutcome(
                succeeded=True,
                inst_id="BTC-USDT-SWAP",
                algo_id="algo-1",
                algo_cl_ord_id="cl-1",
                normalized_stop_loss=Decimal("100"),
                s_code="0",
                s_msg="ok",
            )
        ),
        modify_take_profit=AsyncMock(),
    )
    tm = TradeManager(exchange_adapter=adapter)

    # Ancienne position ouverte en FIXED
    existing_trade = _make_persisted_candidate_trade(
        policy_json=TpSlPolicySnapshot.fixed().to_json(), uid="uid-old"
    )
    existing_trade.id = "tid-old"

    # L'utilisateur passe le slot en DYNAMIC via Telegram
    live_dynamic_cfg = SimpleNamespace(
        dynamic_stop_loss_enabled=True,
        dynamic_take_profit_enabled=False,
    )

    # La position existante reste STRICTEMENT FIXED même à +1R
    await tm.manage(
        trade=existing_trade,
        candles=[FakeCandle(100, 106, 100, 105)],
        config=live_dynamic_cfg,
    )
    assert existing_trade.stop_loss == Decimal("95")
    assert existing_trade.is_be_reached is False
    adapter.modify_stop_loss.assert_not_called()

    # Une nouvelle position créée avec la nouvelle config reçoit un snapshot DYNAMIC
    new_trade = _make_persisted_candidate_trade(
        policy_json=TpSlPolicySnapshot.dynamic(enable_trailing_stop=False).to_json(),
        uid="uid-new",
    )
    new_trade.id = "tid-new"
    await tm.manage(
        trade=new_trade,
        candles=[FakeCandle(100, 106, 100, 105)],
        config=live_dynamic_cfg,
    )
    assert new_trade.stop_loss == Decimal("100")
    assert new_trade.is_be_reached is True
    adapter.modify_stop_loss.assert_awaited_once()


# 5. Deux positions du même slot avec des snapshots différents
@pytest.mark.asyncio
async def test_two_positions_same_slot_different_snapshots(tmp_path: Path) -> None:
    db_path = str(tmp_path / "trading_state_multi.db")
    repo = TradeRepository(sqlite_path=db_path)
    await repo.initialize()
    slot = _demo_slot()

    t_fixed = _make_persisted_candidate_trade(
        slot=slot, symbol="BTCUSDT", policy_json=TpSlPolicySnapshot.fixed().to_json(), uid="uid-f"
    )
    t_dyn = _make_persisted_candidate_trade(
        slot=slot,
        symbol="ETHUSDT",
        policy_json=TpSlPolicySnapshot.dynamic(enable_trailing_stop=False).to_json(),
        uid="uid-d",
    )
    await repo.create(trade=t_fixed)
    await repo.create(trade=t_dyn)

    adapter = SimpleNamespace(
        modify_stop_loss=AsyncMock(
            return_value=ExchangeConditionalMutationOutcome(
                succeeded=True,
                inst_id="ETH-USDT-SWAP",
                algo_id="a1",
                algo_cl_ord_id="c1",
                normalized_stop_loss=Decimal("100"),
                s_code="0",
                s_msg="ok",
            )
        ),
        modify_take_profit=AsyncMock(),
    )
    tm = TradeManager(exchange_adapter=adapter)
    candle = [FakeCandle(100, 106, 100, 105)]

    await tm.manage(trade=t_fixed, candles=candle)
    await tm.manage(trade=t_dyn, candles=candle)

    assert t_fixed.stop_loss == Decimal("95")
    assert t_dyn.stop_loss == Decimal("100")
    adapter.modify_stop_loss.assert_awaited_once()
    await repo.close()


# 6. Ancienne position sans snapshot (migration v1 -> v2) : fallback FIXED
@pytest.mark.asyncio
async def test_legacy_v1_position_without_snapshot_uses_fixed_fallback(tmp_path: Path) -> None:
    db_path = tmp_path / "trading_state_v1.db"
    slot = _demo_slot()
    # Créer une base v1 sans initial_take_profit ni tp_sl_policy_json
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE trading_state_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL);
        INSERT INTO trading_state_meta VALUES ('schema_version', '1', '2026-01-01T00:00:00+00:00');
        CREATE TABLE trades (
            id TEXT PRIMARY KEY, client_trade_uid TEXT NOT NULL, slot_id TEXT NOT NULL,
            trading_mode TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL, status TEXT NOT NULL,
            strategy_name TEXT NOT NULL, strategy_json TEXT NOT NULL,
            timeframe_profile_name TEXT NULL, timeframe_profile_json TEXT NULL,
            capital_profile_json TEXT NOT NULL, risk_profile_json TEXT NOT NULL,
            leverage_profile_json TEXT NOT NULL, entry_price TEXT NOT NULL, quantity TEXT NOT NULL,
            initial_stop_loss TEXT NULL, stop_loss TEXT NOT NULL, take_profit TEXT NOT NULL,
            exit_price TEXT NULL, pnl TEXT NULL, gross_pnl TEXT NULL, net_pnl TEXT NULL,
            pnl_percent TEXT NULL, roe_percent TEXT NULL, reward_risk_ratio TEXT NULL,
            entry_fee TEXT NULL, exit_fee TEXT NULL, fees TEXT NULL, slippage TEXT NULL,
            is_be_reached INTEGER NOT NULL DEFAULT 0, Trailing_activated INTEGER NOT NULL DEFAULT 0,
            last_swing_sl TEXT NULL, exit_reason TEXT NULL, pnl_source TEXT NULL,
            exchange_order_id TEXT NULL, exchange_close_order_id TEXT NULL,
            exchange_position_id TEXT NULL, analysis_time_sec REAL NULL,
            execution_time_sec REAL NULL, created_at TEXT NOT NULL,
            closed_at TEXT NULL, updated_at TEXT NOT NULL,
            UNIQUE (trading_mode, client_trade_uid)
        );
        """
    )
    import json as _json
    from dataclasses import asdict as _asdict
    cap_json = _json.dumps(_asdict(get_capital_profile(1)))
    lev_json = _json.dumps(_asdict(get_leverage_profile(1)))
    conn.execute(
        """
        INSERT INTO trades VALUES (
            'legacy-1', 'uid-legacy', ?, 'demo', 'BTCUSDT', 'BUY', 'OPEN',
            'Strategy 1', '{"id":1,"code":"s1","name":"Strategy 1","description":""}',
            NULL, NULL,
            ?,
            '{"id":1,"type":"percentage","value":1.0,"label":"1%"}',
            ?,
            '100', '1', '95', '95', '115',
            NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, '0',
            0, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
            '2026-01-01T00:00:00+00:00', NULL, '2026-01-01T00:00:00+00:00'
        )
        """,
        (slot.slot_id, cap_json, lev_json),
    )
    conn.commit()
    conn.close()

    repo = TradeRepository(sqlite_path=str(db_path))
    await repo.initialize()
    restored = (await repo.open_trades())[0]
    assert restored.tp_sl_policy_json is None

    adapter = SimpleNamespace(modify_stop_loss=AsyncMock(), modify_take_profit=AsyncMock())
    tm = TradeManager(exchange_adapter=adapter)
    live_dynamic_cfg = SimpleNamespace(dynamic_stop_loss_enabled=True, dynamic_take_profit_enabled=True)
    await tm.manage(trade=restored, candles=[FakeCandle(100, 106, 100, 105)], config=live_dynamic_cfg)

    assert restored.stop_loss == Decimal("95")
    assert restored.is_be_reached is False
    adapter.modify_stop_loss.assert_not_called()
    adapter.modify_take_profit.assert_not_called()
    await repo.close()


# 7. Échec OKX sans mutation locale
@pytest.mark.asyncio
async def test_okx_failure_does_not_mutate_local_snapshot_or_levels() -> None:
    policy_json = TpSlPolicySnapshot.dynamic(enable_trailing_stop=False).to_json()
    trade = _make_persisted_candidate_trade(policy_json=policy_json, uid="uid-fail")
    trade.id = "tid-fail"

    adapter = SimpleNamespace(
        modify_stop_loss=AsyncMock(
            return_value=ExchangeConditionalMutationOutcome(
                succeeded=False,
                inst_id="BTC-USDT-SWAP",
                algo_id="a1",
                algo_cl_ord_id="c1",
                s_code="51000",
                s_msg="rejected",
                error_message="rejected",
            )
        ),
        modify_take_profit=AsyncMock(),
    )
    tm = TradeManager(exchange_adapter=adapter)
    await tm.manage(trade=trade, candles=[FakeCandle(100, 106, 100, 105)])
    assert trade.stop_loss == Decimal("95")
    assert trade.is_be_reached is False
    assert trade.tp_sl_policy_json == policy_json


# 8 & 9. Conservation des protections réelles après redémarrage + réconciliation avant reprise
@pytest.mark.asyncio
async def test_restart_preserves_exchange_protections_and_reconciles_before_resume(tmp_path: Path) -> None:
    db_path = str(tmp_path / "trading_state_resync.db")
    policy_json = TpSlPolicySnapshot.dynamic(enable_trailing_stop=False).to_json()
    repo = TradeRepository(sqlite_path=db_path)
    await repo.initialize()
    trade = _make_persisted_candidate_trade(policy_json=policy_json, uid="uid-resync")
    await repo.create(trade=trade)

    pos_mgr = PositionManager()
    adapter = SimpleNamespace(
        reconcile_pending_orders=AsyncMock(return_value=()),
        get_open_positions=AsyncMock(return_value=(_pos_snap(),)),
        get_pending_conditional_orders=AsyncMock(return_value=(_algo(sl="97", tp="118"),)),
        modify_sl_tp=AsyncMock(),
        close_position=AsyncMock(),
    )
    await resync_open_positions(
        trade_repository=repo, position_manager=pos_mgr, exchange_adapter=adapter
    )
    restored = pos_mgr.all()[0]
    assert restored.stop_loss == Decimal("97")
    assert restored.take_profit == Decimal("118")
    assert restored.tp_sl_policy_json == policy_json
    adapter.modify_sl_tp.assert_not_called()
    await repo.close()


# 10. Prévention du remplacement accidentel d'un snapshot dans update()
@pytest.mark.asyncio
async def test_trade_repository_update_never_overwrites_existing_snapshot(tmp_path: Path) -> None:
    db_path = str(tmp_path / "trading_state_immutable.db")
    original_policy = TpSlPolicySnapshot.fixed().to_json()
    tampered_policy = TpSlPolicySnapshot.dynamic(enable_dynamic_tp=True).to_json()

    repo = TradeRepository(sqlite_path=db_path)
    await repo.initialize()
    trade = _make_persisted_candidate_trade(policy_json=original_policy, uid="uid-imm")
    await repo.create(trade=trade)

    # Tentative de remplacement du snapshot + initial_take_profit via update()
    trade.tp_sl_policy_json = tampered_policy
    trade.initial_take_profit = Decimal("999")
    trade.stop_loss = Decimal("96")
    await repo.update(trade=trade)

    reloaded = (await repo.open_trades())[0]
    assert reloaded.tp_sl_policy_json == original_policy
    assert reloaded.initial_take_profit == Decimal("115")
    assert reloaded.stop_loss == Decimal("96")
    await repo.close()
