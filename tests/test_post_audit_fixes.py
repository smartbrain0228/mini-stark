"""
tests/test_post_audit_fixes.py

Tests ciblés des 3 corrections post-audit :
1. Fallback REST `OkxFuturesGateway.get_ticker()` et intégration Slippage Guard.
2. Arrêt propre isolé `_safe_shutdown_sequence()` dans `main.py`.
3. Nettoyage du texte Telegram `supporté par OKX` dans `telegram/config_commands.py`.

Aucun appel réseau OKX réel, aucune base SQLite réelle `data/*.db`.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from config.trading_mode import TradingEnvironment
from execution.okx_demo_execution_adapter import (
    OkxDemoAdapterError,
    OkxDemoExecutionAdapter,
)
import main as main_mod
from market.okx_futures_gateway import (
    OkxApiError,
    OkxFuturesGateway,
    OkxInvalidResponseError,
    OkxTimeoutError,
)
from market.okx_instruments import OkxSwapInstrument
from market.price_cache import PriceCache


def _instrument() -> OkxSwapInstrument:
    return OkxSwapInstrument(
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


@dataclass(frozen=True)
class _FakeIntent:
    inst_id: str = "BTC-USDT-SWAP"
    cl_ord_id: str = "cid-rest-1"
    internal_uid: str = "uid-rest-1"
    slot_id: str = "demo-01"
    client_trade_uid: str = "ctu-rest-1"
    side: str = "buy"
    pos_side: str = "net"
    td_mode: str = "isolated"
    ord_type: str = "market"
    contracts: Decimal = Decimal("1")
    price: Decimal | None = None
    algo_id: str = ""
    attach_algo_cl_ord_id: str = ""
    order_role: str = "entry"


def _fresh_cache(price: float, *, age_ms: int = 100) -> PriceCache:
    cache = PriceCache(default_max_age_ms=15_000)
    now_ms = int(time.time() * 1000)
    cache.update_from_ticker(
        {
            "market_type": "FUTURES",
            "symbol": "BTCUSDT",
            "instrument_id": "BTC-USDT-SWAP",
            "last": price,
            "exchange_ts_ms": now_ms - age_ms,
            "received_ts_ms": now_ms - age_ms,
        }
    )
    return cache


def _make_gateway() -> OkxFuturesGateway:
    return OkxFuturesGateway(
        api_key="k",
        api_secret="s",
        passphrase="p",
        demo=True,
        environment=TradingEnvironment.DEMO,
        simulated_trading=True,
    )


def _make_adapter(cache: PriceCache | None, get_ticker: AsyncMock | None = None):
    gw = SimpleNamespace(
        environment=TradingEnvironment.DEMO,
        is_demo=True,
        simulated_trading=True,
        place_order=AsyncMock(),
    )
    if get_ticker is not None:
        gw.get_ticker = get_ticker
    repo = SimpleNamespace(get_order_checkpoint_by_client_id=AsyncMock(return_value=None))
    lc = SimpleNamespace(
        trading_mode="demo",
        exchange="OKX",
        repository=repo,
        register_instrument=lambda inst: None,
        create_local_order=AsyncMock(),
    )
    adapter = OkxDemoExecutionAdapter(
        gateway=gw,  # type: ignore[arg-type]
        lifecycle=lc,  # type: ignore[arg-type]
        price_cache=cache,
        max_entry_slippage_pct="0.5",
        max_price_age_ms=5_000,
    )
    return adapter, gw, lc


# ==============================================================================
# Correction 1 — get_ticker() REST & fallback Slippage Guard
# ==============================================================================


@pytest.mark.asyncio
async def test_gateway_get_ticker_valid_and_invalid_responses() -> None:
    gw = _make_gateway()
    now_ms = int(time.time() * 1000)

    # Réponse valide
    gw._request = AsyncMock(  # type: ignore[method-assign]
        return_value={"code": "0", "data": [{"instId": "BTC-USDT-SWAP", "last": "50000.5", "ts": str(now_ms)}]}
    )
    res = await gw.get_ticker("BTC-USDT-SWAP")
    assert res["inst_id"] == "BTC-USDT-SWAP"
    assert res["last"] == Decimal("50000.5")
    assert res["ts_ms"] == now_ms
    gw._request.assert_awaited_once_with("GET", "/api/v5/market/ticker", params={"instId": "BTC-USDT-SWAP"})

    # Prix absent
    gw._request = AsyncMock(return_value={"code": "0", "data": [{"instId": "BTC-USDT-SWAP", "ts": str(now_ms)}]})  # type: ignore[method-assign]
    with pytest.raises(OkxInvalidResponseError):
        await gw.get_ticker("BTC-USDT-SWAP")

    # Prix invalides
    for bad in ("0", "-10", "NaN", "Infinity", "abc"):
        gw._request = AsyncMock(return_value={"code": "0", "data": [{"instId": "BTC-USDT-SWAP", "last": bad}]})  # type: ignore[method-assign]
        with pytest.raises(OkxInvalidResponseError):
            await gw.get_ticker("BTC-USDT-SWAP")

    # Timeout
    gw._request = AsyncMock(side_effect=OkxTimeoutError("timeout"))  # type: ignore[method-assign]
    with pytest.raises(OkxTimeoutError):
        await gw.get_ticker("BTC-USDT-SWAP")

    # Code erreur OKX
    gw._request = AsyncMock(side_effect=OkxApiError(okx_code="51001", okx_msg="Instrument does not exist"))  # type: ignore[method-assign]
    with pytest.raises(OkxApiError):
        await gw.get_ticker("BTC-USDT-SWAP")


@pytest.mark.asyncio
async def test_slippage_guard_cache_valid_does_not_call_rest() -> None:
    ticker_mock = AsyncMock()
    adapter, _, _ = _make_adapter(_fresh_cache(10020.0), get_ticker=ticker_mock)
    sizing = SimpleNamespace(normalized_entry_price=Decimal("10000"))
    await adapter._enforce_entry_slippage_guard(intent=_FakeIntent(), instrument=_instrument(), sizing=sizing)
    ticker_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_slippage_guard_empty_and_stale_cache_use_rest_fallback() -> None:
    now_ms = int(time.time() * 1000)
    ticker_ok = AsyncMock(return_value={"inst_id": "BTC-USDT-SWAP", "last": Decimal("10020"), "ts_ms": now_ms})
    sizing = SimpleNamespace(normalized_entry_price=Decimal("10000"))

    # Cache vide -> REST appelé -> accepté
    adapter_empty, _, _ = _make_adapter(PriceCache(), get_ticker=ticker_ok)
    await adapter_empty._enforce_entry_slippage_guard(intent=_FakeIntent(), instrument=_instrument(), sizing=sizing)
    assert ticker_ok.await_count == 1

    # Cache périmé -> REST appelé -> accepté
    adapter_stale, _, _ = _make_adapter(_fresh_cache(10000.0, age_ms=60_000), get_ticker=ticker_ok)
    await adapter_stale._enforce_entry_slippage_guard(intent=_FakeIntent(), instrument=_instrument(), sizing=sizing)
    assert ticker_ok.await_count == 2


@pytest.mark.asyncio
async def test_slippage_guard_rest_stale_or_error_rejects_fail_closed() -> None:
    sizing = SimpleNamespace(normalized_entry_price=Decimal("10000"))
    stale_ms = int(time.time() * 1000) - 60_000

    # REST périmé -> rejet
    ticker_stale = AsyncMock(return_value={"inst_id": "BTC-USDT-SWAP", "last": Decimal("10000"), "ts_ms": stale_ms})
    adapter_stale, gw1, lc1 = _make_adapter(PriceCache(), get_ticker=ticker_stale)
    with pytest.raises(OkxDemoAdapterError, match="obsolète"):
        await adapter_stale._enforce_entry_slippage_guard(intent=_FakeIntent(), instrument=_instrument(), sizing=sizing)
    gw1.place_order.assert_not_awaited()
    lc1.create_local_order.assert_not_awaited()

    # REST erreur -> rejet
    ticker_err = AsyncMock(side_effect=OkxTimeoutError("REST timeout"))
    adapter_err, gw2, lc2 = _make_adapter(PriceCache(), get_ticker=ticker_err)
    with pytest.raises(OkxDemoAdapterError, match="ticker OKX"):
        await adapter_err._enforce_entry_slippage_guard(intent=_FakeIntent(), instrument=_instrument(), sizing=sizing)
    gw2.place_order.assert_not_awaited()
    lc2.create_local_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_slippage_guard_does_not_apply_to_non_market_or_exit() -> None:
    adapter, _, _ = _make_adapter(PriceCache(), get_ticker=None)
    exit_src = Path(__file__).resolve().parent.parent / "execution" / "okx_demo_execution_adapter.py"
    close_section = exit_src.read_text(encoding="utf-8").split("Persistance SQLite pré-envoi (`CREATED`, `order_role='exit'`)")[1][:300]
    assert "_enforce_entry_slippage_guard" not in close_section

    limit_intent = _FakeIntent(ord_type="limit")
    await adapter._enforce_entry_slippage_guard(
        intent=limit_intent,
        instrument=_instrument(),
        sizing=SimpleNamespace(normalized_entry_price=Decimal("10000")),
    )


# ==============================================================================
# Correction 2 — Arrêt propre sécurisé (_safe_shutdown_sequence)
# ==============================================================================


@pytest.mark.asyncio
async def test_safe_shutdown_sequence_normal_and_deduplicated() -> None:
    tg = SimpleNamespace(stop=AsyncMock())
    mdc = SimpleNamespace(stop=AsyncMock())
    db = SimpleNamespace(close=MagicMock())  # fermeture synchrone
    logger = MagicMock()

    errors = await main_mod._safe_shutdown_sequence(
        [
            ("Arrêt TG", tg, "stop"),
            ("Arrêt MDC", mdc, "stop"),
            ("Fermeture DB", db, "close"),
            ("Double DB", db, "close"),  # doublon ignoré
        ],
        logger,
    )
    assert errors == []
    tg.stop.assert_awaited_once()
    mdc.stop.assert_awaited_once()
    db.close.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("failing_label", ["Arrêt TG", "Arrêt MDC", "Fermeture Adapter"])
async def test_safe_shutdown_sequence_isolates_failures_and_logs(failing_label: str) -> None:
    tg = SimpleNamespace(stop=AsyncMock(side_effect=RuntimeError("tg fail") if failing_label == "Arrêt TG" else None))
    mdc = SimpleNamespace(stop=AsyncMock(side_effect=RuntimeError("mdc fail") if failing_label == "Arrêt MDC" else None))
    repo = SimpleNamespace(close=AsyncMock())
    adapter = SimpleNamespace(close=AsyncMock(side_effect=RuntimeError("adapter fail") if failing_label == "Fermeture Adapter" else None))
    logger = MagicMock()

    errors = await main_mod._safe_shutdown_sequence(
        [
            ("Arrêt TG", tg, "stop"),
            ("Arrêt MDC", mdc, "stop"),
            ("Fermeture Repo", repo, "close"),
            ("Fermeture Adapter", adapter, "close"),
        ],
        logger,
    )
    assert len(errors) == 1
    assert errors[0][0] == failing_label
    tg.stop.assert_awaited_once()
    mdc.stop.assert_awaited_once()
    repo.close.assert_awaited_once()
    adapter.close.assert_awaited_once()
    logger.error.assert_called_once()


# ==============================================================================
# Correction 3 — Nettoyage texte Telegram ("supporté par OKX")
# ==============================================================================


def test_telegram_sl_tf_help_text_references_okx_not_binance() -> None:
    src = (Path(__file__).resolve().parent.parent / "telegram" / "config_commands.py").read_text(encoding="utf-8")
    assert "supporté par OKX" in src
    assert "supporté par Binance" not in src
