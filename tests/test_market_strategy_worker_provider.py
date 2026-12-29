"""
tests/test_market_strategy_worker_provider.py

Vérifie que `MarketStrategyWorker` utilise exclusivement `OKX_PYTHON` par défaut
et rejette tout fournisseur non supporté (aucune sélection implicite de BYBIT).
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from market.candles import CandleStore
from market.market_strategy_worker import MarketStrategyWorker


def _make_worker(**kwargs) -> MarketStrategyWorker:
    return MarketStrategyWorker(
        candle_store=CandleStore(),
        strategy_engine=SimpleNamespace(),  # type: ignore[arg-type]
        orchestrator=SimpleNamespace(),  # type: ignore[arg-type]
        **kwargs,
    )


def test_default_provider_is_okx_python_not_bybit() -> None:
    worker = _make_worker()
    assert worker._market_data_provider == "OKX_PYTHON"
    assert worker._market_data_provider != "BYBIT_PYTHON"


def test_explicit_okx_python_provider_is_accepted() -> None:
    worker = _make_worker(market_data_provider="okx_python")
    assert worker._market_data_provider == "OKX_PYTHON"


@pytest.mark.parametrize("bad_provider", ["BYBIT_PYTHON", "BINANCE", "UNKNOWN"])
def test_unsupported_provider_is_rejected(bad_provider: str) -> None:
    with pytest.raises(ValueError, match="Fournisseur de données non supporté"):
        _make_worker(market_data_provider=bad_provider)
