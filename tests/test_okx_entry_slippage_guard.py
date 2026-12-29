"""
tests/test_okx_entry_slippage_guard.py

Tests unitaires complets (11 scénarios) pour le contrôle de slippage pré-POST
sur les ordres Market OKX Demo (`OkxDemoExecutionAdapter.submit()`).

Vérifie :
1. BUY avec slippage inférieur au seuil : accepté.
2. SELL avec slippage inférieur au seuil : accepté.
3. BUY avec slippage supérieur au seuil : rejeté (zéro POST).
4. SELL avec slippage supérieur au seuil : rejeté (zéro POST).
5. Slippage exactement égal au seuil : accepté (`<=` documenté).
6. Prix courant indisponible : rejeté (zéro POST).
7. Prix obsolète (`PriceCache` périmé sans ticker) : rejeté (zéro POST).
8. Prix prévu invalide (nul / négatif / NaN) : rejeté (zéro POST).
9. Ticker OKX en erreur : rejeté (zéro POST).
10. Nouvelle tentative : contrôle exécuté à nouveau (rejet si prix a dérivé).
11. Validation de `resolve_max_entry_slippage_pct()` (NaN, Inf, <= 0, texte).

Aucun ordre réseau OKX, aucune base réelle `data/*.db`.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from config.settings import resolve_max_entry_slippage_pct
from config.trading_mode import TradingEnvironment
from execution.okx_demo_execution_adapter import (
    OkxDemoAdapterError,
    OkxDemoExecutionAdapter,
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


def _fresh_price_cache(price: float, *, age_ms: int = 100) -> PriceCache:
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


def _make_adapter(
    *,
    price_cache: PriceCache | None = None,
    max_entry_slippage_pct: str = "0.5",
    get_ticker: AsyncMock | None = None,
):
    gateway = SimpleNamespace(
        environment=TradingEnvironment.DEMO,
        is_demo=True,
        simulated_trading=True,
        set_leverage=AsyncMock(),
        place_order=AsyncMock(side_effect=AssertionError("POST ne doit pas être atteint en test de rejet")),
    )
    if get_ticker is not None:
        gateway.get_ticker = get_ticker

    repo = SimpleNamespace(get_order_checkpoint_by_client_id=AsyncMock(return_value=None))
    lifecycle = SimpleNamespace(
        trading_mode="demo",
        exchange="OKX",
        repository=repo,
        register_instrument=lambda inst: None,
        create_local_order=AsyncMock(side_effect=AssertionError("create_local_order ne doit pas être atteint après rejet")),
    )
    adapter = OkxDemoExecutionAdapter(
        gateway=gateway,  # type: ignore[arg-type]
        lifecycle=lifecycle,  # type: ignore[arg-type]
        price_cache=price_cache,
        max_entry_slippage_pct=max_entry_slippage_pct,
        max_price_age_ms=5_000,
    )
    return adapter, gateway, lifecycle


@dataclass(frozen=True)
class _FakeIntent:
    inst_id: str
    cl_ord_id: str
    internal_uid: str
    slot_id: str
    client_trade_uid: str
    side: str
    pos_side: str
    td_mode: str
    ord_type: str
    contracts: Decimal
    price: Decimal | None = None
    algo_id: str = ""
    attach_algo_cl_ord_id: str = ""
    order_role: str = "entry"


def _intent_and_sizing(*, side: str = "buy", planned_price: Decimal = Decimal("10000"), ord_type: str = "market"):
    inst = _instrument()
    intent = _FakeIntent(
        inst_id=inst.inst_id,
        cl_ord_id="cid-slippage-1",
        internal_uid="uid-1",
        slot_id="demo-01",
        client_trade_uid="ctu-1",
        side=side,
        pos_side="net",
        td_mode="isolated",
        ord_type=ord_type,
        contracts=Decimal("1"),
    )
    sizing = SimpleNamespace(
        cl_ord_id="cid-slippage-1",
        normalized_entry_price=planned_price,
        effective_leverage=2,
        required_margin_quote=Decimal("50"),
    )
    return inst, intent, sizing


# 1 & 2. BUY / SELL avec slippage inférieur au seuil : accepté
@pytest.mark.asyncio
@pytest.mark.parametrize("side,current_px", [("buy", 10030.0), ("sell", 9970.0)])
async def test_slippage_below_threshold_accepted(side: str, current_px: float) -> None:
    adapter, _, _ = _make_adapter(
        price_cache=_fresh_price_cache(current_px),
        max_entry_slippage_pct="0.5",
    )
    inst, intent, sizing = _intent_and_sizing(side=side, planned_price=Decimal("10000"))
    # 0.30% <= 0.50% : aucune exception levée.
    await adapter._enforce_entry_slippage_guard(intent=intent, instrument=inst, sizing=sizing)


# 3 & 4. BUY / SELL avec slippage supérieur au seuil : rejeté, zéro POST
@pytest.mark.asyncio
@pytest.mark.parametrize("side,current_px", [("buy", 10100.0), ("sell", 9900.0)])
async def test_slippage_above_threshold_rejected_no_post(side: str, current_px: float) -> None:
    adapter, gateway, lifecycle = _make_adapter(
        price_cache=_fresh_price_cache(current_px),
        max_entry_slippage_pct="0.5",
    )
    inst, intent, sizing = _intent_and_sizing(side=side, planned_price=Decimal("10000"))
    with pytest.raises(OkxDemoAdapterError, match="SLIPPAGE_REJECTED"):
        await adapter.submit(
            intent=intent,
            instrument=inst,
            sizing=sizing,
            preflight_result=SimpleNamespace(order_pos_side="net", leverage_sync_required=False),
        )
    gateway.place_order.assert_not_awaited()
    lifecycle.create_local_order.assert_not_awaited()


# 5. Slippage exactement égal au seuil (0.50% == 0.50%) : accepté (`<=` documenté)
@pytest.mark.asyncio
async def test_slippage_exact_threshold_accepted() -> None:
    adapter, _, _ = _make_adapter(
        price_cache=_fresh_price_cache(10050.0),
        max_entry_slippage_pct="0.5",
    )
    inst, intent, sizing = _intent_and_sizing(side="buy", planned_price=Decimal("10000"))
    await adapter._enforce_entry_slippage_guard(intent=intent, instrument=inst, sizing=sizing)


# 6. Prix courant indisponible : rejet, zéro POST
@pytest.mark.asyncio
async def test_missing_current_price_rejected_no_post() -> None:
    adapter, gateway, lifecycle = _make_adapter(price_cache=PriceCache(), max_entry_slippage_pct="0.5")
    inst, intent, sizing = _intent_and_sizing(side="buy", planned_price=Decimal("10000"))
    with pytest.raises(OkxDemoAdapterError, match="SLIPPAGE_REJECTED"):
        await adapter.submit(
            intent=intent,
            instrument=inst,
            sizing=sizing,
            preflight_result=SimpleNamespace(order_pos_side="net", leverage_sync_required=False),
        )
    gateway.place_order.assert_not_awaited()
    lifecycle.create_local_order.assert_not_awaited()


# 7. Prix obsolète : rejet, zéro POST
@pytest.mark.asyncio
async def test_stale_price_rejected_no_post() -> None:
    adapter, gateway, lifecycle = _make_adapter(
        price_cache=_fresh_price_cache(10000.0, age_ms=60_000),
        max_entry_slippage_pct="0.5",
    )
    inst, intent, sizing = _intent_and_sizing(side="buy", planned_price=Decimal("10000"))
    with pytest.raises(OkxDemoAdapterError, match="obsolète"):
        await adapter.submit(
            intent=intent,
            instrument=inst,
            sizing=sizing,
            preflight_result=SimpleNamespace(order_pos_side="net", leverage_sync_required=False),
        )
    gateway.place_order.assert_not_awaited()
    lifecycle.create_local_order.assert_not_awaited()


# 8. Prix prévu invalide (nul, négatif, NaN) : rejet, zéro POST
@pytest.mark.asyncio
@pytest.mark.parametrize("bad_px", [Decimal("0"), Decimal("-10"), Decimal("NaN")])
async def test_invalid_planned_price_rejected_no_post(bad_px: Decimal) -> None:
    adapter, gateway, lifecycle = _make_adapter(
        price_cache=_fresh_price_cache(10000.0),
        max_entry_slippage_pct="0.5",
    )
    inst, intent, sizing = _intent_and_sizing(side="buy", planned_price=bad_px)
    with pytest.raises(OkxDemoAdapterError, match="SLIPPAGE_REJECTED"):
        await adapter.submit(
            intent=intent,
            instrument=inst,
            sizing=sizing,
            preflight_result=SimpleNamespace(order_pos_side="net", leverage_sync_required=False),
        )
    gateway.place_order.assert_not_awaited()
    lifecycle.create_local_order.assert_not_awaited()


# 9. Ticker OKX en erreur : rejet, zéro POST
@pytest.mark.asyncio
async def test_ticker_error_rejected_no_post() -> None:
    ticker_mock = AsyncMock(side_effect=RuntimeError("OKX ticker timeout"))
    adapter, gateway, lifecycle = _make_adapter(
        price_cache=PriceCache(),
        max_entry_slippage_pct="0.5",
        get_ticker=ticker_mock,
    )
    inst, intent, sizing = _intent_and_sizing(side="buy", planned_price=Decimal("10000"))
    with pytest.raises(OkxDemoAdapterError, match="ticker OKX"):
        await adapter.submit(
            intent=intent,
            instrument=inst,
            sizing=sizing,
            preflight_result=SimpleNamespace(order_pos_side="net", leverage_sync_required=False),
        )
    ticker_mock.assert_awaited_once()
    gateway.place_order.assert_not_awaited()
    lifecycle.create_local_order.assert_not_awaited()


# 10. Nouvelle tentative : le contrôle est réexécuté (passe puis échoue après dérive)
@pytest.mark.asyncio
async def test_retry_reexecutes_slippage_guard() -> None:
    cache = _fresh_price_cache(10010.0)
    adapter, gateway, _ = _make_adapter(price_cache=cache, max_entry_slippage_pct="0.5")
    inst, intent, sizing = _intent_and_sizing(side="buy", planned_price=Decimal("10000"))

    # Tentative 1 : prix frais 10010 (0.10%) => accepté
    await adapter._enforce_entry_slippage_guard(intent=intent, instrument=inst, sizing=sizing)

    # Le marché dérive à 10200 (2.00%) avant une nouvelle tentative => rejeté
    now_ms = int(time.time() * 1000) + 100
    cache.update_from_ticker(
        {
            "market_type": "FUTURES",
            "symbol": "BTCUSDT",
            "instrument_id": "BTC-USDT-SWAP",
            "last": 10200.0,
            "exchange_ts_ms": now_ms,
            "received_ts_ms": now_ms,
        }
    )
    with pytest.raises(OkxDemoAdapterError, match="SLIPPAGE_REJECTED"):
        await adapter.submit(
            intent=intent,
            instrument=inst,
            sizing=sizing,
            preflight_result=SimpleNamespace(order_pos_side="net", leverage_sync_required=False),
        )
    gateway.place_order.assert_not_awaited()


# 11. Validation du paramètre config MAX_ENTRY_SLIPPAGE_PCT
@pytest.mark.parametrize("bad_val", ["0", "-0.5", "NaN", "Infinity", "abc", ""])
def test_resolve_max_entry_slippage_pct_rejects_invalid(bad_val: str) -> None:
    with pytest.raises(ValueError):
        resolve_max_entry_slippage_pct(bad_val)
