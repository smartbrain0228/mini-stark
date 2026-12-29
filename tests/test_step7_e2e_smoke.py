"""
tests/test_step7_e2e_smoke.py

Smoke test de bout en bout (Étape 7 — Dépendances minimales & E2E hors ligne).
Vérifie :
A. Dépendances : 5 runtime dans requirements.txt, 10 anciennes absentes,
   dev séparées dans requirements-dev.txt, contrainte httpx compatible.
B. Pipeline réel hors ligne : Candle -> Strategy_1 / Strategy_2 -> RiskManager -> PaperExecutionEngine.
C. Stockage SQLite WAL sur `tmp_path` : TradeRepository, SignalRepository, OkxExecutionLifecycleService.
D. Sécurité : 5 verrous anti-LIVE actifs (zéro ordre réel possible).
E. Démarrage et arrêt hors ligne de `main.py` sans appel réseau Telegram ni OKX.

ZÉRO ÉCRITURE DANS `data/*.db`. ZÉRO RÉSEAU OKX. ZÉRO TELEGRAM RÉEL. ZÉRO LIVE.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import importlib
import importlib.metadata as md
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.settings import ENABLE_LIVE_TRADING, OKX_DEMO_TRADING, OKX_PRIVATE_WS_URL
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile as get_timeframe_profile
from config.trading_mode import TradingEnvironment
from core.models.slot_config import SlotConfig
from core.slot_registry import get_slot
from execution.risk_manager import RiskManager
from market.candles import Candle
from market.okx_execution_lifecycle_service import OkxExecutionLifecycleService
from market.okx_futures_gateway import OkxFuturesGateway, OkxLiveModeForbiddenError
from market.okx_instruments import OkxSwapInstrument
from market.okx_order_lifecycle import OkxLifecycleSecurityError, OrderIdentity
from market.okx_private_ws import OkxPrivateWebSocketClient
from market.resolver import StrategyDataPayload
from paper.execution_engine import PaperExecutionEngine
from paper.models import VirtualBalance
from paper.sqlite_repository import SqlitePaperRepository
from storage.signals import SignalRepository
from storage.trades import TradeRepository
from strategy.models import SignalStatus, Trade, TradePlan, TradeSide, TradeStatus
from strategy.strategy_engine import StrategyEngine
from tests.test_step1_baseline_parity import (
    build_bullish_htf_series,
    build_strategy_1_ltf_ready_series,
    build_strategy_2_ltf_series,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _parse_req_names(path: Path) -> list[str]:
    names: list[str] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or line.startswith("-r "):
            continue
        for sep in ("==", ">=", "<=", "~=", "!=", ">", "<", ";"):
            if sep in line:
                line = line.split(sep, 1)[0].strip()
        names.append(line.lower())
    return names


# ==============================================================================
# A. Dépendances minimales & compatibilité
# ==============================================================================


def test_step7_a_minimal_requirements_and_dev_separation() -> None:
    req_txt = (PROJECT_ROOT / "requirements.txt").read_text(encoding="utf-8")
    req_names = _parse_req_names(PROJECT_ROOT / "requirements.txt")
    assert req_names == [
        "python-telegram-bot",
        "httpx",
        "websockets",
        "python-dotenv",
        "loguru",
    ]
    assert "httpx>=0.27.0,<0.29.0" in req_txt

    forbidden = (
        "binance-connector",
        "binance-futures-connector",
        "supabase",
        "pandas",
        "numpy",
        "requests",
        "python-dateutil",
        "pytz",
        "fastapi",
        "uvicorn",
    )
    for old_pkg in forbidden:
        assert old_pkg not in req_names, f"Ancienne dépendance présente : {old_pkg}"

    dev_txt = (PROJECT_ROOT / "requirements-dev.txt").read_text(encoding="utf-8")
    assert "-r requirements.txt" in dev_txt
    dev_names = _parse_req_names(PROJECT_ROOT / "requirements-dev.txt")
    assert dev_names == ["pytest", "pytest-asyncio"]

    # Vérification de la contrainte httpx installée face à python-telegram-bot
    httpx_ver = md.version("httpx")
    parts = tuple(int(p) for p in httpx_ver.split(".")[:2])
    assert (0, 27) <= parts < (0, 29), f"Version httpx incompatible : {httpx_ver}"


# ==============================================================================
# B. Pipeline réel hors ligne : Candle -> Strategy 1/2 -> RiskManager -> Paper Trading
# ==============================================================================


@pytest.mark.asyncio
async def test_step7_b_full_strategy_risk_paper_pipeline(tmp_path: Path) -> None:
    engine = StrategyEngine()
    rm = RiskManager()
    paper_repo = SqlitePaperRepository(
        balance=VirtualBalance(account_id="paper-main", initial_balance=Decimal("1000")),
        sqlite_path=str(tmp_path / "paper_e2e.db"),
    )
    await paper_repo.initialize()
    paper = PaperExecutionEngine(repository=paper_repo)

    try:
        # 1. Strategy_1 -> Signal READY réel
        spot_htf = build_bullish_htf_series()
        fut_htf = build_bullish_htf_series()
        ltf_s1 = build_strategy_1_ltf_ready_series(end_ts=fut_htf[-1].time)
        sig1 = await engine.evaluate(
            strategy=get_strategy("strategy_1"),
            payload=StrategyDataPayload.from_legacy(
                symbol="BTCUSDT",
                spot_htf=spot_htf,
                futures_htf=fut_htf,
                futures_ltf=ltf_s1,
            ),
        )
        assert sig1.status == SignalStatus.READY
        assert sig1.trade_plan is not None

        # 2. Strategy_2 -> Signal READY réel
        ltf_s2 = build_strategy_2_ltf_series(end_ts=fut_htf[-1].time, mode="ready")
        sig2 = await engine.evaluate(
            strategy=get_strategy("strategy_2"),
            payload=StrategyDataPayload.from_legacy(
                symbol="BTCUSDT",
                spot_htf=spot_htf,
                futures_htf=fut_htf,
                futures_ltf=ltf_s2,
            ),
        )
        assert sig2.status == SignalStatus.READY
        assert sig2.trade_plan is not None

        # 3. RiskManager réel sur le TradePlan de Strategy_1
        slot_cfg = SlotConfig(
            asset_symbol="BTCUSDT",
            strategy=get_strategy("strategy_1"),
            strategy_timeframe_profile=get_timeframe_profile(6),
            execution_mode=TradingMode.AUTO,
            capital_max=1000.0,
            risk_type=RiskType.FIXED,
            risk_max=10.0,
            leverage_max=5,
            max_positions=1,
        )
        assert rm.validate(trade_plan=sig1.trade_plan) is True
        qty, lev = rm.calculate_quantity(
            slot_config=slot_cfg,
            trade_plan=sig1.trade_plan,
            account_balance=float(paper.get_balance().available_balance),
        )
        assert qty > 0 and lev >= 1

        # 4. Soumission et cycle complet Paper Trading
        order = await paper.submit_signal(
            slot_id="paper-01",
            symbol="BTCUSDT",
            strategy="Strategy_1",
            trade_plan=sig1.trade_plan,
            quantity=Decimal(str(qty)),
            leverage=lev,
            source_candle_time=ltf_s1[-1].time,
        )
        assert order is not None

        # Bougie qui touche l'entrée
        entry = float(sig1.trade_plan.entry_price)
        tp = float(sig1.trade_plan.take_profit)
        sl = float(sig1.trade_plan.stop_loss)
        fill_candle = Candle(
            time=ltf_s1[-1].time + 60_000,
            open=entry,
            high=entry + 0.1,
            low=entry - 0.1,
            close=entry,
            volume=50.0,
        )
        await paper.process_candle(fill_candle, symbol="BTCUSDT")
        assert len(paper_repo.open_positions("BTCUSDT")) == 1

        # Bougie qui touche le Take Profit sans toucher le Stop Loss
        tp_candle = Candle(
            time=ltf_s1[-1].time + 120_000,
            open=entry,
            high=max(entry, tp) + 0.5,
            low=min(entry, tp) if tp < entry else entry,
            close=tp,
            volume=50.0,
        )
        # Sécurise que la bougie ne touche pas le SL
        if sig1.trade_plan.side == TradeSide.BUY:
            tp_candle = Candle(
                time=ltf_s1[-1].time + 120_000,
                open=entry,
                high=tp + 1.0,
                low=max(entry, sl + 0.5),
                close=tp,
                volume=50.0,
            )
        await paper.process_candle(tp_candle, symbol="BTCUSDT")
        assert len(paper_repo.closed_positions()) == 1
    finally:
        await paper_repo.close()


# ==============================================================================
# C. Stockage SQLite WAL isolé sur tmp_path
# ==============================================================================


@pytest.mark.asyncio
async def test_step7_c_storage_repositories_and_okx_lifecycle(tmp_path: Path) -> None:
    state_db = tmp_path / "trading_state.db"
    okx_db = tmp_path / "exchange_journal_outbox.db"

    t_repo = TradeRepository(sqlite_path=str(state_db))
    s_repo = SignalRepository(sqlite_path=str(state_db))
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
    okx_svc = OkxExecutionLifecycleService(
        sqlite_path=str(okx_db),
        instruments=(btc_swap,),
        trading_mode=TradingEnvironment.DEMO,
        exchange="OKX",
    )

    try:
        await t_repo.initialize()
        await s_repo.initialize()
        rep = await okx_svc.initialize_and_restore()
        assert rep.is_clean

        from config.capital_profiles import get_profile as get_cap
        from config.leverage_profiles import get_profile as get_lev
        from config.risk_profiles import get_profile as get_risk
        from strategy.models import Bias, Signal

        trade = Trade(
            symbol="BTCUSDT",
            strategy=get_strategy("strategy_1"),
            timeframe_profile=get_timeframe_profile(6),
            side=TradeSide.BUY,
            status=TradeStatus.OPEN,
            entry_price=Decimal("95000.12345678"),
            quantity=Decimal("0.02"),
            initial_stop_loss=Decimal("94500.00"),
            stop_loss=Decimal("94500.00"),
            take_profit=Decimal("96500.00"),
            capital_profile=get_cap(7),
            risk_profile=get_risk(3),
            leverage_profile=get_lev(4),
            slot=get_slot("demo-01"),
        )
        await t_repo.create(trade=trade)
        assert trade.id is not None

        reloaded = await t_repo.get(trade_id=trade.id)
        assert reloaded is not None
        assert reloaded.entry_price == Decimal("95000.12345678")

        sig = Signal(
            strategy="Strategy_1",
            status=SignalStatus.READY,
            spot_bias=Bias.BULLISH,
            futures_bias=Bias.BULLISH,
            reason="E2E smoke signal",
            trade_plan=TradePlan(
                side=TradeSide.BUY,
                entry_price=95000.0,
                stop_loss=94500.0,
                take_profit=96500.0,
                risk_per_unit=500.0,
                reward_per_unit=1500.0,
                reward_risk_ratio=3.0,
            ),
        )
        sig_id = await s_repo.create(signal=sig, slot_id="demo-01", symbol="BTCUSDT")
        assert (await s_repo.get(signal_id=sig_id)) is not None

        res = await okx_svc.create_local_order(
            inst_id="BTC-USDT-SWAP",
            side="buy",
            requested_contracts=Decimal("2"),
            cl_ord_id="ms7smokeord001",
            ord_id="777001",
            requested_price=Decimal("95000.0"),
            slot_id="demo-01",
            client_trade_uid=trade.client_trade_uid or "uid-s7",
            order_role="entry",
        )
        assert res.persisted_reconciliation_version == 1
    finally:
        await okx_svc.close()
        await s_repo.close()
        await t_repo.close()


# ==============================================================================
# D. Sécurité : les 5 verrous anti-LIVE actifs
# ==============================================================================


def test_step7_d_all_five_anti_live_locks() -> None:
    # 1. ENABLE_LIVE_TRADING == False
    assert ENABLE_LIVE_TRADING is False
    # 2. OKX_DEMO_TRADING == True & WS privé simulé brokerId=9999
    assert OKX_DEMO_TRADING is True
    assert "wspap.okx.com" in OKX_PRIVATE_WS_URL
    assert "brokerId=9999" in OKX_PRIVATE_WS_URL
    # 3. OkxFuturesGateway rejette le mode LIVE
    with pytest.raises(OkxLiveModeForbiddenError):
        OkxFuturesGateway(
            api_key="k",
            api_secret="s",
            passphrase="p",
            demo=False,
            environment=TradingEnvironment.LIVE,
            simulated_trading=False,
        )
    # 4. OkxPrivateWebSocketClient rejette le mode LIVE
    with pytest.raises(OkxLiveModeForbiddenError):
        OkxPrivateWebSocketClient(
            api_key="k",
            api_secret="s",
            passphrase="p",
            url="wss://ws.okx.com:8443/ws/v5/private",
            demo=False,
            environment=TradingEnvironment.LIVE,
        )
    # 5. OrderIdentity rejette trading_mode='live'
    with pytest.raises(OkxLifecycleSecurityError):
        OrderIdentity(
            exchange="OKX",
            trading_mode="live",
            inst_id="BTC-USDT-SWAP",
            cl_ord_id="liveblocked1",
        )


# ==============================================================================
# E. Démarrage et arrêt hors ligne de main.py
# ==============================================================================


@pytest.mark.asyncio
async def test_step7_e_offline_main_startup_and_shutdown(tmp_path: Path) -> None:
    main_mod = importlib.import_module("main")
    started = asyncio.Event()

    async def _fake_tg_start(*args, **kwargs) -> None:
        started.set()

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
        await asyncio.wait_for(started.wait(), timeout=10.0)
        await asyncio.sleep(0.05)
        assert not task.done(), f"main() s'est arrêté : {task.exception()}"
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
