"""
tests/test_step4_sqlite_migration.py

Suite complète de tests d'intégration hors-ligne pour l'Étape 4 (Migration SQLite WAL).
Couvre strictement les 11 catégories exigées :
1. CRUD complet `TradeRepository` (avec `timeframe_profile` standard et `None`, `is_be_reached`).
2. CRUD complet `SignalRepository` (immutabilité `Signal`, `PremiumDiscountResult` + `Zone` enum,
   `PremiumDiscountZone`, sous-événements directionnels, `TradePlan`, sérialisation récursive `Decimal`/`datetime`).
3. Persistance des identifiants UUID et timestamps UTC après fermeture/réouverture SQLite WAL.
4. Précision exacte `Decimal` stockée en `TEXT` SQLite (zéro dérive `float`).
5. Transactions atomiques `BEGIN IMMEDIATE` et `ROLLBACK` intégral en cas d'erreur (pas de mutation de `trade.id`).
6. Idempotence, unicité (`client_trade_uid`, `id`) et interdiction stricte des trades `PAPER`.
7. Concurrence SQLite WAL (`asyncio.gather` lectures/écritures parallèles sans `database is locked`).
8. Persistance non bloquante des signaux `READY` dans `SlotOrchestrator` (sans et avec notifications Telegram,
   déduplication `ProgressionTracker`, protection anti-backfill `MarketStrategyWorker`).
9. Resynchronisation des positions ouvertes au redémarrage (`resync_open_positions` avec mock OKX Demo hors-ligne).
10. Isolation complète Paper Trading (`paper_trading.db`) / `TradeRepository` (`trading_state.db`) /
    `OkxExecutionLifecycleService` (`exchange_journal_outbox.db`) / `SqliteSlotConfigRepository` (`slot_configs.db`).
11. Absence totale de dépendance Supabase sur les chemins migrés (audit AST + compatibilité Telegram hors-ligne).

EXCLUSIVEMENT SUR BASES TEMPORAIRES `tmp_path`.
ZÉRO APPEL RÉSEAU. ZÉRO CONNEXION SUPABASE. ZÉRO ORDRE OKX. ZÉRO ORDRE LIVE.
"""

from __future__ import annotations

import ast
import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
import sqlite3
from typing import Any
from uuid import UUID

import pytest

from config.capital_profiles import get_profile as get_capital_profile
from config.leverage_profiles import get_profile as get_leverage_profile
from config.mode import TradingMode
from config.risk_profiles import RiskType, get_profile as get_risk_profile
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile as get_timeframe_profile
from config.trading_mode import TradingEnvironment
from core.models.slot_config import SlotConfig
from core.models.timeframe_roles import TimeframeRoleConfig
from core.slot_orchestrator import SlotOrchestrator, SlotRuntimeState
from core.slot_registry import get_slot
from core.startup import resync_open_positions
from execution.exchange_interface import (
    ExchangeAccountSnapshot,
    ExchangeClosePositionResult,
    ExchangeConditionalMutationOutcome,
    ExchangeConditionalOrderSnapshot,
    ExchangeExecutionInterface,
    ExchangeExecutionSummary,
    ExchangeHealthSnapshot,
    ExchangeLeverageSyncResult,
    ExchangeOrderMutationOutcome,
    ExchangeOrderSubmissionResult,
    ExchangePositionSnapshot,
    ExchangePreflightReport,
    ExchangeReconciliationOutcome,
)
from execution.execution_engine import ExecutionEngine
from execution.order_manager import OrderManager
from execution.position_manager import PositionManager
from execution.risk_manager import RiskManager
from execution.trade_manager import TradeManager
from itc.models import PremiumDiscountResult, Zone as ItcZone
from market.candles import Candle, CandleStore
from market.market_strategy_worker import MarketCandleEvent, MarketStrategyWorker, MarketType
from market.okx_execution_lifecycle_service import OkxExecutionLifecycleService
from market.okx_instruments import OkxSwapInstrument
from paper.execution_engine import PaperExecutionEngine
from paper.models import VirtualBalance
from paper.sqlite_repository import SqlitePaperRepository
from storage.signals import SignalRepository, _deserialize_recursive, _serialize_recursive
from storage.sqlite_slot_configs import SqliteSlotConfigRepository
from storage.trades import TradeRepository
from strategy.models import (
    Bias,
    BosEvent,
    FvgEvent,
    MssEvent,
    PremiumDiscountZone,
    Signal,
    SignalStatus,
    SweepEvent,
    Trade,
    TradePlan,
    TradeSide,
    TradeStatus,
)
from strategy.strategy_engine import StrategyEngine


# ==============================================================================
# Helpers de test hors-ligne
# ==============================================================================


def _make_demo_trade(
    *,
    slot_id: str = "demo-01",
    symbol: str = "BTCUSDT",
    side: TradeSide = TradeSide.BUY,
    status: TradeStatus = TradeStatus.OPEN,
    entry_price: Decimal = Decimal("95000.25"),
    quantity: Decimal = Decimal("0.015"),
    stop_loss: Decimal = Decimal("94500.00"),
    take_profit: Decimal = Decimal("96500.00"),
    timeframe_profile_none: bool = False,
    client_trade_uid: str | None = None,
    created_at: datetime | None = None,
) -> Trade:
    slot = get_slot(slot_id)
    tf_prof = None if timeframe_profile_none else get_timeframe_profile(6)
    return Trade(
        symbol=symbol,
        strategy=get_strategy("strategy_1"),
        timeframe_profile=tf_prof,  # type: ignore[arg-type]
        side=side,
        status=status,
        entry_price=entry_price,
        quantity=quantity,
        initial_stop_loss=stop_loss,
        stop_loss=stop_loss,
        take_profit=take_profit,
        capital_profile=get_capital_profile(7),
        risk_profile=get_risk_profile(3),
        leverage_profile=get_leverage_profile(4),
        slot=slot,
        client_trade_uid=client_trade_uid,
        created_at=created_at,
    )


def _make_ready_signal(
    *,
    use_itc_pd: bool = True,
    entry_price: float = 95000.0,
    stop_loss: float = 94500.0,
    take_profit: float = 96500.0,
    signal_id: str | None = None,
    created_at: str | None = None,
) -> Signal:
    pd_obj: Any
    if use_itc_pd:
        pd_obj = PremiumDiscountResult(
            spot_high=97000.0,
            spot_low=93000.0,
            spot_midpoint=95000.0,
            futures_high=97050.0,
            futures_low=92950.0,
            futures_midpoint=95000.0,
            spot_zone=ItcZone.DISCOUNT,
            futures_zone=ItcZone.DISCOUNT,
            is_discount=True,
            is_premium=False,
            is_valid=True,
            reason="Aligned discount zone",
        )
    else:
        pd_obj = PremiumDiscountZone(
            high=97000.0,
            low=93000.0,
            midpoint=95000.0,
            current_price=94200.0,
            is_premium=False,
            is_discount=True,
        )

    return Signal(
        strategy="Strategy_1",
        status=SignalStatus.READY,
        spot_bias=Bias.BULLISH,
        futures_bias=Bias.BULLISH,
        reason="[BTCUSDT] Setup SMC complet validé.",
        premium_discount=pd_obj,
        sweep=SweepEvent(
            direction=Bias.BULLISH,
            swept_pivot_index=4,
            swept_price=94100.0,
            candle_index=10,
            candle_time=1_700_000_600_000,
            extreme_price=94050.0,
            close_price=94180.0,
        ),
        mss=MssEvent(
            direction=Bias.BULLISH,
            pivot_index=7,
            pivot_price=94600.0,
            candle_index=12,
            candle_time=1_700_000_720_000,
            close_price=94750.0,
        ),
        fvg=FvgEvent(
            direction=Bias.BULLISH,
            start_index=11,
            middle_index=12,
            end_index=13,
            lower_price=94800.0,
            upper_price=95200.0,
            midpoint=entry_price,
            candle_time=1_700_000_780_000,
        ),
        bos=BosEvent(
            direction=Bias.BULLISH,
            pivot_index=7,
            pivot_price=94600.0,
            candle_index=12,
            candle_time=1_700_000_720_000,
            close_price=94750.0,
        ),
        trade_plan=TradePlan(
            side=TradeSide.BUY,
            entry_price=entry_price,
            stop_loss=stop_loss,
            take_profit=take_profit,
            risk_per_unit=entry_price - stop_loss,
            reward_per_unit=take_profit - entry_price,
            reward_risk_ratio=(take_profit - entry_price) / (entry_price - stop_loss),
        ),
        id=signal_id,
        created_at=created_at,
    )


def _make_dummy_orchestrator(
    *,
    trade_repo: TradeRepository,
    signal_repo: SignalRepository | None = None,
    slot_config_repo: SqliteSlotConfigRepository | None = None,
    notification_manager: Any | None = None,
    position_manager: PositionManager | None = None,
    paper_engine: PaperExecutionEngine | None = None,
) -> SlotOrchestrator:
    pos_mgr = position_manager or PositionManager()
    risk_mgr = RiskManager()
    ord_mgr = OrderManager(demo_gateway=None, live_gateway=None)
    trd_mgr = TradeManager(order_manager=ord_mgr, exchange_adapter=None)
    exec_eng = ExecutionEngine(
        order_manager=ord_mgr,
        position_manager=pos_mgr,
        risk_manager=risk_mgr,
        trade_manager=trd_mgr,
        trade_repository=trade_repo,
    )
    orch = SlotOrchestrator(
        demo_gateway=None,
        live_gateway=None,
        execution_engine=exec_eng,
        notification_manager=notification_manager,
        slot_config_repository=slot_config_repo,
        position_manager=pos_mgr,
        trade_repository=trade_repo,
        signal_repository=signal_repo,
        paper_engine=paper_engine,
        risk_manager=risk_mgr,
    )
    exec_eng.set_orchestrator(orch)
    return orch


class _MockOfflineOkxDemoAdapter(ExchangeExecutionInterface):
    """Adaptateur OKX Demo 100 % hors-ligne pour tester `resync_open_positions` sans réseau."""

    def __init__(
        self,
        *,
        positions: tuple[ExchangePositionSnapshot, ...] = (),
        algos: tuple[ExchangeConditionalOrderSnapshot, ...] = (),
        summaries: dict[str, ExchangeExecutionSummary] | None = None,
    ) -> None:
        self._positions = positions
        self._algos = algos
        self._summaries = summaries or {}
        self.reconcile_called = 0

    @property
    def exchange_name(self) -> str:
        return "OKX"

    @property
    def environment(self) -> TradingEnvironment:
        return TradingEnvironment.DEMO

    @property
    def is_demo(self) -> bool:
        return True

    async def initialize(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def check_health(self) -> ExchangeHealthSnapshot:
        return ExchangeHealthSnapshot(
            exchange="OKX",
            environment=TradingEnvironment.DEMO,
            is_demo=True,
            reachable=True,
        )

    async def get_account_snapshot(self, *, currency: str = "USDT") -> ExchangeAccountSnapshot:
        return ExchangeAccountSnapshot(
            exchange="OKX",
            environment=TradingEnvironment.DEMO,
            currency=currency,
            total_equity=Decimal("1000"),
            currency_equity=Decimal("1000"),
            available_balance=Decimal("1000"),
            cash_balance=Decimal("1000"),
            unrealized_pnl=Decimal("0"),
            frozen_margin=Decimal("0"),
        )

    async def get_account_config(self) -> dict[str, Any]:
        return {"acct_lv": "2", "pos_mode": "net_mode"}

    async def get_open_positions(self, *, symbol: str | None = None) -> tuple[ExchangePositionSnapshot, ...]:
        return self._positions

    async def get_position(self, *, symbol: str, pos_side: str | None = None) -> ExchangePositionSnapshot | None:
        return None

    async def get_pending_conditional_orders(
        self, *, symbol: str | None = None
    ) -> tuple[ExchangeConditionalOrderSnapshot, ...]:
        return self._algos

    async def validate_preflight(self, **kwargs: Any) -> ExchangePreflightReport:
        raise NotImplementedError

    async def sync_leverage(self, **kwargs: Any) -> ExchangeLeverageSyncResult:
        raise NotImplementedError

    async def place_order(self, **kwargs: Any) -> ExchangeOrderSubmissionResult:
        raise NotImplementedError

    async def cancel_order(self, **kwargs: Any) -> ExchangeOrderMutationOutcome:
        raise NotImplementedError

    async def amend_order(self, **kwargs: Any) -> ExchangeOrderMutationOutcome:
        raise NotImplementedError

    async def modify_stop_loss(self, **kwargs: Any) -> ExchangeConditionalMutationOutcome:
        raise NotImplementedError

    async def modify_take_profit(self, **kwargs: Any) -> ExchangeConditionalMutationOutcome:
        raise NotImplementedError

    async def modify_sl_tp(self, **kwargs: Any) -> ExchangeConditionalMutationOutcome:
        raise NotImplementedError

    async def cancel_conditional_orders(self, **kwargs: Any) -> tuple[ExchangeConditionalMutationOutcome, ...]:
        return ()

    async def close_position(self, **kwargs: Any) -> ExchangeClosePositionResult:
        raise NotImplementedError

    async def reconcile_order(self, **kwargs: Any) -> ExchangeReconciliationOutcome:
        raise NotImplementedError

    async def get_execution_summary(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        cl_ord_id: str | None = None,
    ) -> ExchangeExecutionSummary:
        if order_id and order_id in self._summaries:
            return self._summaries[order_id]
        return ExchangeExecutionSummary(
            order_id=order_id,
            cl_ord_id=cl_ord_id,
            inst_id=f"{symbol.replace('USDT', '')}-USDT-SWAP",
            confirmed=False,
        )

    async def reconcile_pending_orders(self) -> tuple[ExchangeReconciliationOutcome, ...]:
        self.reconcile_called += 1
        return ()


# ==============================================================================
# 1. CRUD TradeRepository
# ==============================================================================


@pytest.mark.asyncio
async def test_cat01_trade_repository_crud_and_nullable_timeframe_profile(tmp_path: Path) -> None:
    db_path = tmp_path / "trading_state.db"
    repo = TradeRepository(sqlite_path=str(db_path))
    await repo.initialize()

    try:
        # 1. Création d'un trade standard + d'un trade avec timeframe_profile=None (rôles MTF)
        t1 = _make_demo_trade(slot_id="demo-01", symbol="BTCUSDT", side=TradeSide.BUY)
        t2 = _make_demo_trade(
            slot_id="demo-02",
            symbol="ETHUSDT",
            side=TradeSide.SELL,
            entry_price=Decimal("3200.50"),
            quantity=Decimal("0.25"),
            stop_loss=Decimal("3250.00"),
            take_profit=Decimal("3050.00"),
            timeframe_profile_none=True,
        )
        await repo.create(trade=t1)
        await repo.create(trade=t2)

        assert t1.id is not None and t2.id is not None
        assert len(await repo.all()) == 2
        assert len(await repo.open_trades()) == 2

        slot_d1 = get_slot("demo-01")
        slot_d2 = get_slot("demo-02")
        assert len(await repo.get_open_trades_for_slot(slot=slot_d1)) == 1
        open_d2 = await repo.get_open_trade_by_slot(slot=slot_d2)
        assert open_d2 is not None and open_d2.timeframe_profile is None
        assert await repo.count_executed_trades_for_slot(slot=slot_d1) == 1

        # 2. Mise à jour OPEN -> CLOSED avec is_be_reached=True, frais et PnL
        t1.status = TradeStatus.CLOSED
        t1.is_be_reached = True
        t1.last_swing_sl = Decimal("95100.00")
        t1.exit_price = Decimal("96500.00")
        t1.entry_fee = Decimal("0.28500075")
        t1.exit_fee = Decimal("0.86850000")
        t1.fees = t1.entry_fee + t1.exit_fee
        t1.gross_pnl = Decimal("22.49625000")
        t1.net_pnl = t1.gross_pnl - t1.fees
        t1.pnl = t1.net_pnl
        t1.exit_reason = "TAKE_PROFIT"
        t1.pnl_source = "EXCHANGE_CONFIRMED"
        t1.exchange_order_id = "okx-ord-1001"
        t1.exchange_close_order_id = "okx-ord-1002"
        t1.analysis_time = timedelta(milliseconds=125)
        t1.execution_time = timedelta(milliseconds=340)
        t1.closed_at = datetime(2026, 12, 18, 12, 30, 0, tzinfo=timezone.utc)
        await repo.update(trade=t1)

        reloaded_t1 = await repo.get(trade_id=t1.id)
        assert reloaded_t1 is not None
        assert reloaded_t1.status == TradeStatus.CLOSED
        assert reloaded_t1.is_be_reached is True
        assert reloaded_t1.last_swing_sl == Decimal("95100.00")
        assert reloaded_t1.exit_reason == "TAKE_PROFIT"
        assert reloaded_t1.exchange_order_id == "okx-ord-1001"
        assert reloaded_t1.analysis_time == timedelta(milliseconds=125)
        assert await repo.upsert_trade_journal(trade=reloaded_t1) is True

        # 3. Vérification open_trades, get_closed_trades et get_realized_pnl
        assert len(await repo.open_trades()) == 1
        assert await repo.count_executed_trades_for_slot(slot=slot_d1) == 1
        closed_demo = await repo.get_closed_trades(trading_mode=TradingEnvironment.DEMO, limit=10, offset=0)
        assert len(closed_demo) == 1 and closed_demo[0].id == t1.id
        assert await repo.get_closed_trades(trading_mode=TradingEnvironment.PAPER) == []

        rpnl = await repo.get_realized_pnl(trading_mode=TradingEnvironment.DEMO)
        assert rpnl == pytest.approx(float(t1.net_pnl), rel=0, abs=1e-12)

        # 4. Suppression
        await repo.delete(trade_id=t2.id)
        assert await repo.get(trade_id=t2.id) is None
        assert len(await repo.all()) == 1

        # 5. Mise à jour d'un trade inexistant -> RuntimeError
        ghost = _make_demo_trade(slot_id="demo-03")
        ghost.id = "00000000-0000-0000-0000-000000000000"
        with pytest.raises(RuntimeError):
            await repo.update(trade=ghost)
    finally:
        await repo.close()


# ==============================================================================
# 2. CRUD SignalRepository & Immutabilité / Modèles PremiumDiscount
# ==============================================================================


@pytest.mark.asyncio
async def test_cat02_signal_repository_crud_immutability_and_dual_pd_models(tmp_path: Path) -> None:
    db_path = tmp_path / "trading_state.db"
    repo = SignalRepository(sqlite_path=str(db_path))
    await repo.initialize()

    try:
        sig_itc = _make_ready_signal(
            use_itc_pd=True,
            created_at="2026-12-18T10:00:00+00:00",
        )
        sig_zone = _make_ready_signal(
            use_itc_pd=False,
            entry_price=95100.0,
            created_at="2026-12-18T10:05:00+00:00",
        )

        # Vérification stricte de l'immutabilité de Signal
        with pytest.raises(Exception):
            sig_itc.id = "mutate-forbidden"  # type: ignore[misc]

        id1 = await repo.create(signal=sig_itc, slot_id="paper-01", symbol="BTCUSDT")
        id2 = await repo.create(signal=sig_zone, slot_id="demo-01", symbol="BTCUSDT")

        # L'objet source immuable n'a pas été muté
        assert sig_itc.id is None
        assert id1 != id2

        loaded1 = await repo.get(signal_id=id1)
        loaded2 = await repo.get(signal_id=id2)
        assert loaded1 is not None and loaded2 is not None

        assert loaded1.id == id1
        assert isinstance(loaded1.premium_discount, PremiumDiscountResult)
        assert loaded1.premium_discount.spot_zone == ItcZone.DISCOUNT
        assert loaded1.premium_discount.futures_zone == ItcZone.DISCOUNT
        assert loaded1.sweep == sig_itc.sweep
        assert loaded1.mss == sig_itc.mss
        assert loaded1.fvg == sig_itc.fvg
        assert loaded1.bos == sig_itc.bos
        assert loaded1.trade_plan == sig_itc.trade_plan

        assert loaded2.id == id2
        assert isinstance(loaded2.premium_discount, PremiumDiscountZone)
        assert loaded2.premium_discount == sig_zone.premium_discount

        # Ordre antéchronologique de get_recent_signals
        recents = await repo.get_recent_signals(limit=5)
        assert [s.id for s in recents] == [id2, id1]
        assert len(await repo.all()) == 2

        # Sérialisation récursive Decimal & datetime UTC
        nested = {
            "price": Decimal("96543.123456789012345"),
            "ts": datetime(2026, 12, 18, 8, 15, 30),
        }
        restored_nested = _deserialize_recursive(_serialize_recursive(nested))
        assert restored_nested["price"] == Decimal("96543.123456789012345")
        assert restored_nested["ts"] == datetime(2026, 12, 18, 8, 15, 30, tzinfo=timezone.utc)

        await repo.delete(signal_id=id1)
        assert await repo.get(signal_id=id1) is None
        assert len(await repo.all()) == 1
    finally:
        await repo.close()


# ==============================================================================
# 3. Persistance des UUID et mode WAL après redémarrage
# ==============================================================================


@pytest.mark.asyncio
async def test_cat03_persistent_uuids_and_wal_mode_across_reopen(tmp_path: Path) -> None:
    db_path = tmp_path / "trading_state.db"

    t_repo1 = TradeRepository(sqlite_path=str(db_path))
    s_repo1 = SignalRepository(sqlite_path=str(db_path))
    trade = _make_demo_trade(slot_id="demo-01")
    await t_repo1.create(trade=trade)
    sig_id = await s_repo1.create(signal=_make_ready_signal(), slot_id="demo-01", symbol="BTCUSDT")

    orig_trade_id = trade.id
    orig_client_uid = trade.client_trade_uid
    orig_created_at = trade.created_at
    assert orig_trade_id is not None and orig_client_uid is not None and orig_created_at is not None
    # Valide le format UUID v4
    assert str(UUID(orig_trade_id)) == orig_trade_id
    assert str(UUID(orig_client_uid)) == orig_client_uid
    assert str(UUID(sig_id)) == sig_id
    assert orig_created_at.tzinfo == timezone.utc

    await s_repo1.close()
    await t_repo1.close()

    # Vérification directe SQLite du mode WAL
    raw_conn = sqlite3.connect(str(db_path))
    try:
        jmode = raw_conn.execute("PRAGMA journal_mode;").fetchone()[0]
        assert str(jmode).lower() == "wal"
    finally:
        raw_conn.close()

    # Réouverture sur de nouvelles instances
    t_repo2 = TradeRepository(sqlite_path=str(db_path))
    s_repo2 = SignalRepository(sqlite_path=str(db_path))
    try:
        reloaded_trade = await t_repo2.get(trade_id=orig_trade_id)
        reloaded_sig = await s_repo2.get(signal_id=sig_id)
        assert reloaded_trade is not None
        assert reloaded_trade.id == orig_trade_id
        assert reloaded_trade.client_trade_uid == orig_client_uid
        assert reloaded_trade.created_at == orig_created_at
        assert reloaded_sig is not None and reloaded_sig.id == sig_id
    finally:
        await s_repo2.close()
        await t_repo2.close()


# ==============================================================================
# 4. Précision exacte Decimal stockée en TEXT (zéro float en base)
# ==============================================================================


@pytest.mark.asyncio
async def test_cat04_exact_decimal_text_precision_without_float_drift(tmp_path: Path) -> None:
    db_path = tmp_path / "trading_state.db"
    repo = TradeRepository(sqlite_path=str(db_path))
    await repo.initialize()

    exact_values: dict[str, Decimal] = {
        "entry_price": Decimal("96432.123456789012345678"),
        "quantity": Decimal("0.003456789123456789"),
        "initial_stop_loss": Decimal("95999.999999999999999999"),
        "stop_loss": Decimal("96100.000000000000000001"),
        "take_profit": Decimal("97888.888888888888888888"),
        "exit_price": Decimal("97888.888888888888888887"),
        "pnl": Decimal("5.035743210987654321"),
        "gross_pnl": Decimal("5.093602482098765432"),
        "net_pnl": Decimal("5.035743210987654321"),
        "pnl_percent": Decimal("1.510301876543210987"),
        "roe_percent": Decimal("7.551509382716054935"),
        "reward_risk_ratio": Decimal("3.369230769230769231"),
        "entry_fee": Decimal("0.019999999999999999"),
        "exit_fee": Decimal("0.037859271111111112"),
        "fees": Decimal("0.057859271111111111"),
        "slippage": Decimal("0.000000000000000007"),
        "last_swing_sl": Decimal("96050.555555555555555555"),
    }

    try:
        trade = _make_demo_trade(slot_id="demo-01")
        trade.status = TradeStatus.CLOSED
        trade.closed_at = datetime(2026, 12, 18, 15, 0, 0, tzinfo=timezone.utc)
        for field_name, dec_val in exact_values.items():
            setattr(trade, field_name, dec_val)

        await repo.create(trade=trade)
        assert trade.id is not None

        # Vérification SQL brute : chaque colonne est de type SQLite 'text' et égale à str(dec_val)
        raw_conn = sqlite3.connect(str(db_path))
        try:
            cols_expr = ", ".join([f"typeof({c}), {c}" for c in exact_values])
            raw_row = raw_conn.execute(
                f"SELECT {cols_expr} FROM trades WHERE id = ?",
                (trade.id,),
            ).fetchone()
            assert raw_row is not None
            for idx, (col_name, expected_dec) in enumerate(exact_values.items()):
                sql_type = raw_row[2 * idx]
                sql_text = raw_row[2 * idx + 1]
                assert sql_type == "text", f"Colonne {col_name} stockée en {sql_type} au lieu de text"
                assert sql_text == str(expected_dec)
        finally:
            raw_conn.close()

        # Vérification de l'objet Trade désérialisé (égalité Decimal + exposant exact)
        loaded = await repo.get(trade_id=trade.id)
        assert loaded is not None
        for col_name, expected_dec in exact_values.items():
            actual = getattr(loaded, col_name)
            assert isinstance(actual, Decimal)
            assert actual == expected_dec
            assert actual.as_tuple() == expected_dec.as_tuple()
    finally:
        await repo.close()


# ==============================================================================
# 5. Transactions atomiques et ROLLBACK en cas d'échec
# ==============================================================================


@pytest.mark.asyncio
async def test_cat05_atomic_transactions_and_rollback_on_error(tmp_path: Path) -> None:
    db_path = tmp_path / "trading_state.db"
    repo = TradeRepository(sqlite_path=str(db_path))
    await repo.initialize()

    try:
        t_valid = _make_demo_trade(slot_id="demo-01", client_trade_uid="uid-fixed-01")
        await repo.create(trade=t_valid)
        assert t_valid.id is not None

        # Échec transactionnel sur create (symbole vide -> CHECK SQLite échoue) :
        # ROLLBACK effectué et trade.id DOIT rester None en mémoire !
        t_bad = _make_demo_trade(slot_id="demo-02", symbol="   ", client_trade_uid="uid-bad-symbol")
        with pytest.raises(ValueError):
            await repo.create(trade=t_bad)
        assert t_bad.id is None
        assert repo._require_conn().in_transaction is False
        assert len(await repo.all()) == 1

        # Échec transactionnel sur update (conflit UNIQUE client_trade_uid avec un second trade) :
        t_second = _make_demo_trade(slot_id="demo-02", symbol="ETHUSDT", client_trade_uid="uid-fixed-02")
        await repo.create(trade=t_second)
        assert t_second.id is not None

        t_second.client_trade_uid = "uid-fixed-01"
        t_second.stop_loss = Decimal("11111.11")
        with pytest.raises(ValueError):
            await repo.update(trade=t_second)

        assert repo._require_conn().in_transaction is False
        reloaded_second = await repo.get(trade_id=t_second.id)
        assert reloaded_second is not None
        assert reloaded_second.client_trade_uid == "uid-fixed-02"
        assert reloaded_second.stop_loss != Decimal("11111.11")
    finally:
        await repo.close()


# ==============================================================================
# 6. Idempotence, unicité et interdiction stricte des trades PAPER
# ==============================================================================


@pytest.mark.asyncio
async def test_cat06_idempotence_uniqueness_and_paper_prohibition(tmp_path: Path) -> None:
    # Interdiction de cibler paper_trading.db
    with pytest.raises(ValueError):
        TradeRepository(sqlite_path=str(tmp_path / "paper_trading.db"))
    with pytest.raises(ValueError):
        SignalRepository(sqlite_path=str(tmp_path / "paper_trading.db"))

    db_path = tmp_path / "trading_state.db"
    t_repo = TradeRepository(sqlite_path=str(db_path))
    s_repo = SignalRepository(sqlite_path=str(db_path))
    await t_repo.initialize()
    await s_repo.initialize()

    try:
        # 1. Rejet strict de tout trade appartenant à un slot PAPER
        paper_trade = _make_demo_trade(slot_id="paper-01")
        with pytest.raises(ValueError, match="VIOLATION ISOLATION"):
            await t_repo.create(trade=paper_trade)
        assert paper_trade.id is None

        # 2. Rejet SQLite natif d'un INSERT 'paper' brut via contrainte CHECK
        raw_conn = sqlite3.connect(str(db_path))
        try:
            with pytest.raises(sqlite3.IntegrityError):
                raw_conn.execute(
                    """
                    INSERT INTO trades (
                        id, client_trade_uid, slot_id, trading_mode, symbol, side, status,
                        strategy_name, strategy_json, capital_profile_json, risk_profile_json,
                        leverage_profile_json, entry_price, quantity, stop_loss, take_profit,
                        created_at, updated_at
                    ) VALUES (
                        'id-paper', 'uid-paper', 'paper-01', 'paper', 'BTCUSDT', 'BUY', 'OPEN',
                        'Strategy_1', '{}', '{}', '{}', '{}', '100', '1', '95', '110',
                        '2026-12-18T00:00:00+00:00', '2026-12-18T00:00:00+00:00'
                    )
                    """
                )
        finally:
            raw_conn.close()

        # 3. Rejet d'un double create() sur un trade déjà doté d'un id ou d'un client_trade_uid dupliqué
        t1 = _make_demo_trade(slot_id="demo-01", client_trade_uid="dup-uid-100")
        await t_repo.create(trade=t1)
        with pytest.raises(ValueError):
            await t_repo.create(trade=t1)

        t1_clone = _make_demo_trade(slot_id="demo-02", client_trade_uid="dup-uid-100")
        with pytest.raises(ValueError):
            await t_repo.create(trade=t1_clone)
        assert t1_clone.id is None

        # 4. Rejet d'un signal avec id déjà existant
        sig = _make_ready_signal(signal_id="fixed-signal-id-001")
        await s_repo.create(signal=sig)
        with pytest.raises(ValueError):
            await s_repo.create(signal=sig)
    finally:
        await s_repo.close()
        await t_repo.close()


# ==============================================================================
# 7. Concurrence SQLite WAL
# ==============================================================================


@pytest.mark.asyncio
async def test_cat07_sqlite_wal_concurrent_reads_and_writes(tmp_path: Path) -> None:
    db_path = tmp_path / "trading_state.db"
    t_repo = TradeRepository(sqlite_path=str(db_path), busy_timeout_ms=5000)
    s_repo = SignalRepository(sqlite_path=str(db_path), busy_timeout_ms=5000)
    await t_repo.initialize()
    await s_repo.initialize()

    demo_slots = ["demo-01", "demo-02", "demo-03", "demo-04", "demo-05"]

    async def _write_and_close_trade(idx: int) -> str:
        t = _make_demo_trade(
            slot_id=demo_slots[idx % len(demo_slots)],
            entry_price=Decimal("90000") + Decimal(idx),
        )
        await t_repo.create(trade=t)
        assert t.id is not None
        if idx % 2 == 0:
            t.status = TradeStatus.CLOSED
            t.exit_price = t.entry_price + Decimal("100")
            t.net_pnl = Decimal("1.50")
            t.pnl = Decimal("1.50")
            t.closed_at = datetime.now(timezone.utc)
            await t_repo.update(trade=t)
        return t.id

    async def _write_signal(idx: int) -> str:
        sig = _make_ready_signal(entry_price=90000.0 + float(idx))
        return await s_repo.create(signal=sig, slot_id="demo-01", symbol="BTCUSDT")

    async def _concurrent_reader(idx: int) -> int:
        await asyncio.sleep(0.001 * (idx % 3))
        opens = await t_repo.open_trades()
        closed = await t_repo.get_closed_trades(trading_mode=TradingEnvironment.DEMO, limit=5)
        sigs = await s_repo.get_recent_signals(limit=5)
        return len(opens) + len(closed) + len(sigs)

    try:
        results = await asyncio.gather(
            *[_write_and_close_trade(i) for i in range(12)],
            *[_write_signal(i) for i in range(12)],
            *[_concurrent_reader(i) for i in range(16)],
        )
        assert len(results) == 40
        assert len(await t_repo.all()) == 12
        assert len(await t_repo.get_closed_trades(trading_mode=TradingEnvironment.DEMO)) == 6
        assert len(await s_repo.all()) == 12

        raw_conn = sqlite3.connect(str(db_path))
        try:
            chk = raw_conn.execute("PRAGMA integrity_check;").fetchone()[0]
            assert chk == "ok"
        finally:
            raw_conn.close()
    finally:
        await s_repo.close()
        await t_repo.close()


# ==============================================================================
# 8. Persistance non bloquante des signaux READY dans SlotOrchestrator
# ==============================================================================


@pytest.mark.asyncio
async def test_cat08_slot_orchestrator_ready_signal_persistence_and_no_backfill(tmp_path: Path) -> None:
    db_path = tmp_path / "trading_state.db"
    t_repo = TradeRepository(sqlite_path=str(db_path))
    s_repo = SignalRepository(sqlite_path=str(db_path))
    await t_repo.initialize()
    await s_repo.initialize()

    try:
        # Orchestrateur SANS notification_manager (headless) : la persistance READY doit fonctionner !
        orch = _make_dummy_orchestrator(
            trade_repo=t_repo,
            signal_repo=s_repo,
            notification_manager=None,
        )
        slot = get_slot("paper-01")
        cfg = SlotConfig(
            asset_symbol="BTCUSDT",
            strategy=get_strategy("strategy_1"),
            strategy_timeframe_profile=get_timeframe_profile(6),
            timeframe_roles=TimeframeRoleConfig.from_legacy_profile(get_timeframe_profile(6)),
            execution_mode=TradingMode.AUTO,
            capital_max=1000.0,
            risk_type=RiskType.FIXED,
            risk_max=10.0,
            leverage_max=5,
            max_positions=1,
        )
        orch.load_slot(slot, cfg)

        # 1. Protection anti-backfill dans MarketStrategyWorker : is_backfill_replay=True -> 0 signal persisté
        store = CandleStore()
        worker = MarketStrategyWorker(
            candle_store=store,
            strategy_engine=StrategyEngine(),
            orchestrator=orch,
            market_data_provider="OKX_PYTHON",
        )
        worker.register_slots(orch.get_loaded_slots().values())
        backfill_evt = MarketCandleEvent(
            symbol="BTCUSDT",
            timeframe="1m",
            candle=Candle(time=1_700_000_000_000, open=95000.0, high=95100.0, low=94900.0, close=95050.0, volume=12.0),
            market_type=MarketType.FUTURES,
            is_closed=True,
            is_backfill_replay=True,
        )
        await worker._handle_event(backfill_evt)
        assert len(await s_repo.all()) == 0

        # 2. Signal intermédiaire WAITING_FVG -> non persisté dans SignalRepository
        waiting_sig = Signal(
            strategy="Strategy_1",
            status=SignalStatus.WAITING_FVG,
            spot_bias=Bias.BULLISH,
            futures_bias=Bias.BULLISH,
            reason="Waiting FVG",
        )
        dummy_candle = [Candle(time=1_700_000_060_000, open=95000.0, high=95100.0, low=94900.0, close=95050.0, volume=10.0)]
        await orch.on_strategy_evaluated(
            slot=slot,
            slot_config=cfg,
            signal=waiting_sig,
            fut_htf=dummy_candle,
            fut_ltf=dummy_candle,
        )
        assert len(await s_repo.all()) == 0

        # 3. Premier signal READY -> persisté 1 seule fois
        ready_sig = _make_ready_signal(entry_price=95000.0, stop_loss=94500.0, take_profit=96500.0)
        await orch.on_strategy_evaluated(
            slot=slot,
            slot_config=cfg,
            signal=ready_sig,
            fut_htf=dummy_candle,
            fut_ltf=dummy_candle,
        )
        persisted = await s_repo.all()
        assert len(persisted) == 1
        assert persisted[0].status == SignalStatus.READY
        assert persisted[0].trade_plan == ready_sig.trade_plan

        # 4. Même signal READY sur la bougie suivante -> dédupliqué par ProgressionTracker (toujours 1)
        await orch.on_strategy_evaluated(
            slot=slot,
            slot_config=cfg,
            signal=ready_sig,
            fut_htf=dummy_candle,
            fut_ltf=dummy_candle,
        )
        assert len(await s_repo.all()) == 1

        # 5. Reset via NO_BIAS puis nouveau signal READY -> persisté (total = 2)
        no_bias_sig = Signal(
            strategy="Strategy_1",
            status=SignalStatus.NO_BIAS,
            spot_bias=Bias.NEUTRAL,
            futures_bias=Bias.NEUTRAL,
            reason="Reset",
        )
        await orch.on_strategy_evaluated(
            slot=slot,
            slot_config=cfg,
            signal=no_bias_sig,
            fut_htf=dummy_candle,
            fut_ltf=dummy_candle,
        )
        await orch.on_strategy_evaluated(
            slot=slot,
            slot_config=cfg,
            signal=ready_sig,
            fut_htf=dummy_candle,
            fut_ltf=dummy_candle,
        )
        assert len(await s_repo.all()) == 2
    finally:
        await s_repo.close()
        await t_repo.close()


# ==============================================================================
# 9. Resynchronisation des positions ouvertes après redémarrage
# ==============================================================================


@pytest.mark.asyncio
async def test_cat09_restart_resync_open_positions_with_offline_okx_mock(tmp_path: Path) -> None:
    db_path = tmp_path / "trading_state.db"

    # Phase A : Avant redémarrage — 2 positions DEMO ouvertes enregistrées en SQLite WAL
    repo_before = TradeRepository(sqlite_path=str(db_path))
    await repo_before.initialize()
    t_active = _make_demo_trade(
        slot_id="demo-01",
        symbol="BTCUSDT",
        side=TradeSide.BUY,
        quantity=Decimal("0.010"),
        stop_loss=Decimal("94500"),
        take_profit=Decimal("96500"),
    )
    t_closed_ext = _make_demo_trade(
        slot_id="demo-02",
        symbol="ETHUSDT",
        side=TradeSide.SELL,
        entry_price=Decimal("3200"),
        quantity=Decimal("0.20"),
        stop_loss=Decimal("3250"),
        take_profit=Decimal("3050"),
    )
    t_closed_ext.exchange_close_order_id = "okx-close-999"
    await repo_before.create(trade=t_active)
    await repo_before.create(trade=t_closed_ext)
    id_active = t_active.id
    id_closed_ext = t_closed_ext.id
    assert id_active is not None and id_closed_ext is not None
    await repo_before.close()

    # Phase B : Redémarrage à froid avec PositionManager vide et mock OKX Demo hors-ligne
    repo_after = TradeRepository(sqlite_path=str(db_path))
    await repo_after.initialize()
    pos_mgr = PositionManager()
    orch = _make_dummy_orchestrator(trade_repo=repo_after, position_manager=pos_mgr)

    slot_d1 = get_slot("demo-01")
    cfg_d1 = SlotConfig(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_timeframe_profile(6),
        timeframe_roles=TimeframeRoleConfig.from_legacy_profile(get_timeframe_profile(6)),
        execution_mode=TradingMode.AUTO,
        capital_max=1000.0,
        risk_type=RiskType.FIXED,
        risk_max=10.0,
        leverage_max=5,
        max_positions=1,
    )
    ctx_d1 = orch.load_slot(slot_d1, cfg_d1)
    ctx_d1.state = SlotRuntimeState.STOPPED

    mock_adapter = _MockOfflineOkxDemoAdapter(
        positions=(
            ExchangePositionSnapshot(
                exchange="OKX",
                environment=TradingEnvironment.DEMO,
                inst_id="BTC-USDT-SWAP",
                symbol="BTCUSDT",
                pos_side="net",
                net_side="BUY",
                mgn_mode="isolated",
                contracts=Decimal("2"),
                base_quantity=Decimal("0.020"),
                entry_price=Decimal("95000.25"),
                mark_price=Decimal("95200.00"),
                liquidation_price=Decimal("80000.00"),
                leverage=Decimal("5"),
                margin=Decimal("380.00"),
                unrealized_pnl=Decimal("3.995"),
            ),
        ),
        algos=(
            ExchangeConditionalOrderSnapshot(
                inst_id="BTC-USDT-SWAP",
                algo_id="algo-sl-tp-1",
                algo_cl_ord_id="cl-algo-1",
                ord_type="oco",
                side="sell",
                pos_side="net",
                td_mode="isolated",
                state="live",
                contracts=Decimal("2"),
                base_quantity=Decimal("0.020"),
                tp_trigger_px=Decimal("96800.00"),
                sl_trigger_px=Decimal("94650.00"),
                reduce_only=True,
            ),
        ),
        summaries={
            "okx-close-999": ExchangeExecutionSummary(
                order_id="okx-close-999",
                cl_ord_id=None,
                inst_id="ETH-USDT-SWAP",
                confirmed=True,
                avg_price=Decimal("3050.00"),
                executed_contracts=Decimal("2"),
                executed_base_qty=Decimal("0.20"),
                fees=Decimal("0.35"),
                closed_pnl=Decimal("29.65"),
                exec_time=datetime(2026, 12, 18, 16, 0, 0, tzinfo=timezone.utc),
            )
        },
    )

    try:
        restored = await resync_open_positions(
            trade_repository=repo_after,
            position_manager=pos_mgr,
            exchange_adapter=mock_adapter,
            orchestrator=orch,
        )
        assert restored == 1
        assert mock_adapter.reconcile_called == 1

        # demo-01 restauré en mémoire avec quantité et SL/TP réalignés + slot STOPPED -> STOP_PENDING
        in_mem = pos_mgr.all_for_slot(slot_d1)
        assert len(in_mem) == 1
        assert in_mem[0].id == id_active
        assert in_mem[0].quantity == Decimal("0.020")
        assert in_mem[0].stop_loss == Decimal("94650.00")
        assert in_mem[0].take_profit == Decimal("96800.00")
        assert ctx_d1.state == SlotRuntimeState.STOP_PENDING

        # demo-02 absent sur OKX Demo -> clôturé proprement en SQLite WAL avec PnL confirmé
        closed_db = await repo_after.get(trade_id=id_closed_ext)
        assert closed_db is not None
        assert closed_db.status == TradeStatus.CLOSED
        assert closed_db.exit_reason == "EXTERNAL_SYNC"
        assert closed_db.exit_price == Decimal("3050.00")
        assert closed_db.net_pnl == Decimal("29.65")
        assert closed_db.pnl_source == "EXCHANGE_CONFIRMED"
        assert len(await repo_after.open_trades()) == 1
    finally:
        await repo_after.close()


# ==============================================================================
# 10. Isolation Paper Trading / TradeRepository / OKX Lifecycle / SlotConfigs
# ==============================================================================


@pytest.mark.asyncio
async def test_cat10_strict_four_database_isolation(tmp_path: Path) -> None:
    paper_db = tmp_path / "paper_trading.db"
    state_db = tmp_path / "trading_state.db"
    okx_db = tmp_path / "exchange_journal_outbox.db"
    slots_db = tmp_path / "slot_configs.db"

    paper_repo = SqlitePaperRepository(
        balance=VirtualBalance(account_id="paper-main", initial_balance=Decimal("1000")),
        sqlite_path=str(paper_db),
    )
    trade_repo = TradeRepository(sqlite_path=str(state_db))
    signal_repo = SignalRepository(sqlite_path=str(state_db))
    slot_repo = SqliteSlotConfigRepository(sqlite_path=str(slots_db))

    btc_swap = OkxSwapInstrument(
        inst_id="BTC-USDT-SWAP",
        uly="BTC-USDT",
        base_ccy="BTC",
        quote_ccy="USDT",
        settle_ccy="USDT",
        ct_val=Decimal("0.01"),
        ct_val_ccy="BTC",
        ct_mult=Decimal("1"),
        lot_sz=Decimal("1"),
        min_sz=Decimal("1"),
        tick_sz=Decimal("0.1"),
        state="live",
        ct_type="linear",
        lever=Decimal("100"),
    )
    okx_service = OkxExecutionLifecycleService(
        sqlite_path=str(okx_db),
        instruments=(btc_swap,),
        trading_mode=TradingEnvironment.DEMO,
        exchange="OKX",
    )

    try:
        await paper_repo.initialize()
        await trade_repo.initialize()
        await signal_repo.initialize()
        await slot_repo.initialize()
        report0 = await okx_service.initialize_and_restore()
        assert report0.is_clean

        # 1. Paper Trading exécute un cycle complet dans paper_trading.db
        paper_engine = PaperExecutionEngine(repository=paper_repo)
        plan = TradePlan(
            side=TradeSide.BUY,
            entry_price=100.0,
            stop_loss=95.0,
            take_profit=110.0,
            risk_per_unit=5.0,
            reward_per_unit=10.0,
            reward_risk_ratio=2.0,
        )
        await paper_engine.submit_signal(
            slot_id="paper-01",
            symbol="BTCUSDT",
            strategy="Strategy_1",
            trade_plan=plan,
            quantity=Decimal("1"),
            leverage=2,
            source_candle_time=1_000,
        )
        await paper_engine.process_candle(
            Candle(time=2_000, open=101.0, high=102.0, low=99.5, close=100.5, volume=10.0),
            symbol="BTCUSDT",
        )
        await paper_engine.process_candle(
            Candle(time=3_000, open=101.0, high=112.0, low=100.5, close=111.0, volume=10.0),
            symbol="BTCUSDT",
        )
        assert len(paper_repo.closed_positions()) == 1

        # 2. TradeRepository enregistre un trade DEMO dans trading_state.db (0 trade PAPER)
        demo_trade = _make_demo_trade(slot_id="demo-01")
        await trade_repo.create(trade=demo_trade)
        assert len(await trade_repo.all()) == 1
        assert all(t.slot.trading_mode == TradingEnvironment.DEMO for t in await trade_repo.all())

        # 3. OkxExecutionLifecycleService enregistre et restaure un ordre DEMO dans exchange_journal_outbox.db
        created_ord = await okx_service.create_local_order(
            inst_id="BTC-USDT-SWAP",
            side="buy",
            requested_contracts=Decimal("2"),
            cl_ord_id="ms4testclord01",
            ord_id="99887766",
            requested_price=Decimal("95000.0"),
            slot_id="demo-01",
            client_trade_uid=demo_trade.client_trade_uid or "uid-demo-01",
            order_role="entry",
        )
        assert created_ord.persisted_reconciliation_version == 1
        await okx_service.close()

        okx_service_reopened = OkxExecutionLifecycleService(
            sqlite_path=str(okx_db),
            instruments=(btc_swap,),
            trading_mode=TradingEnvironment.DEMO,
            exchange="OKX",
        )
        report1 = await okx_service_reopened.initialize_and_restore()
        assert report1.is_clean
        assert created_ord.internal_uid in report1.restored_order_uids
        await okx_service_reopened.close()

        # 4. SqliteSlotConfigRepository persiste une configuration de slot dans slot_configs.db
        slot_p1 = get_slot("paper-01")
        cfg_p1 = SlotConfig(
            asset_symbol="BTCUSDT",
            strategy=get_strategy("strategy_1"),
            strategy_timeframe_profile=get_timeframe_profile(6),
            timeframe_roles=TimeframeRoleConfig.from_legacy_profile(get_timeframe_profile(6)),
            execution_mode=TradingMode.AUTO,
            capital_max=1000.0,
            risk_type=RiskType.FIXED,
            risk_max=10.0,
            leverage_max=1,
            max_positions=1,
        )
        await slot_repo.save(slot=slot_p1, config=cfg_p1)
        loaded_cfg = await slot_repo.get(slot=slot_p1)
        assert loaded_cfg is not None and loaded_cfg.asset_symbol == "BTCUSDT"
    finally:
        await okx_service.close()
        await slot_repo.close()
        await signal_repo.close()
        await trade_repo.close()
        await paper_repo.close()


# ==============================================================================
# 11. Absence de dépendance Supabase sur tous les chemins migrés
# ==============================================================================


def test_cat11_zero_supabase_dependency_on_migrated_paths() -> None:
    project_root = Path(__file__).resolve().parent.parent

    migrated_files = (
        "storage/trades.py",
        "storage/signals.py",
        "storage/__init__.py",
        "market/okx_lifecycle_repository.py",
        "market/okx_execution_lifecycle_service.py",
        "core/slot_orchestrator.py",
        "core/read_service.py",
        "telegram/config_commands.py",
        "main.py",
    )
    forbidden_modules = {
        "supabase",
        "postgrest",
        "storage.supabase",
        "storage.exchange_outbox",
        "storage.slot_configs",
        "paper.journal_sync",
    }

    for rel_path in migrated_files:
        file_path = project_root / rel_path
        tree = ast.parse(file_path.read_text(encoding="utf-8"), filename=rel_path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name not in forbidden_modules, (
                        f"Import interdit '{alias.name}' trouvé dans {rel_path}"
                    )
                    assert not alias.name.startswith("supabase."), (
                        f"Import interdit '{alias.name}' trouvé dans {rel_path}"
                    )
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if node.level == 1 and rel_path.startswith("storage/"):
                    full_mod = f"storage.{mod}" if mod else "storage"
                else:
                    full_mod = mod
                assert full_mod not in forbidden_modules, (
                    f"From-import interdit '{full_mod}' trouvé dans {rel_path}"
                )
                if full_mod == "storage":
                    imported_names = {a.name for a in node.names}
                    assert "SupabaseManager" not in imported_names, (
                        f"SupabaseManager encore importé dans {rel_path}"
                    )
                if full_mod == "paper":
                    imported_names = {a.name for a in node.names}
                    assert "PaperJournalSyncWorker" not in imported_names, (
                        f"PaperJournalSyncWorker encore importé dans {rel_path}"
                    )

    # Vérifie que DashboardManager et ConfigCommands s'instancient hors-ligne sans erreur
    from storage.supabase import SUPABASE
    from telegram.config_commands import ConfigCommands
    from telegram.dashboard_manager import DashboardManager

    assert SUPABASE.is_connected is False
    cfg_cmd = ConfigCommands()
    assert isinstance(cfg_cmd._repository, SqliteSlotConfigRepository)
    dash = DashboardManager()
    assert dash is not None
