from typing import Any

from .advanced_cache import (
    AdvancedMarketCache,
    FundingRateEntry,
    LiquidationEntry,
    OpenInterestEntry,
)
from .candles import CandleStore
from .okx_futures_gateway import OkxFuturesGateway
from .okx_market_data import (
    OKX_BUSINESS_WS_URL,
    OKX_PUBLIC_WS_URL,
    OKX_REST_URL,
    OkxPythonMarketDataClient,
    OkxPythonWsAdapter,
    OkxRestCandleClient,
    okx_inst_id,
)
from .okx_private_ws import (
    DEFAULT_OKX_DEMO_PRIVATE_WS_URL,
    OkxPrivateWebSocketClient,
    normalize_okx_demo_private_ws_url,
)
from .price_cache import PriceCache, PriceEntry
from .subscriptions import (
    ConsumerType,
    MarketCandleEvent,
    MarketSubscription,
    MarketSubscriptionRegistry,
    MarketType,
    SubscriptionConsumer,
)

_WORKER_EXPORTS = {
    "MIN_CANDLES",
    "MIN_CANDLES_HTF",
    "MIN_CANDLES_LTF",
    "MarketStrategyWorker",
    "StrategySettings",
}


def __getattr__(name: str) -> Any:
    if name in _WORKER_EXPORTS:
        from . import market_strategy_worker as _msw

        return getattr(_msw, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

__all__ = [
    "AdvancedMarketCache",
    "CandleStore",
    "ConsumerType",
    "DEFAULT_OKX_DEMO_PRIVATE_WS_URL",
    "FundingRateEntry",
    "LiquidationEntry",
    "MIN_CANDLES",
    "MIN_CANDLES_HTF",
    "MIN_CANDLES_LTF",
    "MarketCandleEvent",
    "MarketStrategyWorker",
    "MarketSubscription",
    "MarketSubscriptionRegistry",
    "MarketType",
    "OKX_BUSINESS_WS_URL",
    "OKX_PUBLIC_WS_URL",
    "OKX_REST_URL",
    "OkxFuturesGateway",
    "OkxPrivateWebSocketClient",
    "OkxPythonMarketDataClient",
    "OkxPythonWsAdapter",
    "OkxRestCandleClient",
    "OpenInterestEntry",
    "PriceCache",
    "PriceEntry",
    "StrategySettings",
    "SubscriptionConsumer",
    "normalize_okx_demo_private_ws_url",
    "okx_inst_id",
]
