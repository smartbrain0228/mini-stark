"""Native asynchronous OKX market-data engine (Spot & SWAP).

Provides 100% Python market-data reception, validation, gap backfill, caching,
and distribution for Stark:
- Business WebSocket (`wss://ws.okx.com:8443/ws/v5/business`): Spot & SWAP closed candles.
- Public WebSocket (`wss://ws.okx.com:8443/ws/v5/public`): Spot & SWAP tickers,
  plus SWAP Open Interest, Funding Rate, and Liquidations.
- REST candle backfill (`/api/v5/market/candles`) for initial warm-up and gap recovery.
- Heartbeat ping/pong, dead-connection detection, and exponential backoff reconnect
  across both WebSocket lanes.
- Deterministic distribution to `CandleStore`, `PriceCache`, `AdvancedMarketCache`,
  `MarketStrategyWorker`, and `AdvancedPersistenceWorker`.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import inspect
import json
import logging
import time
from dataclasses import asdict, dataclass
from decimal import Decimal, InvalidOperation
from typing import Any, Awaitable, Callable, Protocol

import httpx
import websockets

from config.assets import ASSET_MAP
from market.advanced_cache import AdvancedMarketCache
from market.candles import Candle, CandleStore
from market.price_cache import PriceCache
from market.subscriptions import (
    MarketCandleEvent,
    MarketSubscriptionRegistry,
    MarketType,
)

logger = logging.getLogger(__name__)

OKX_BUSINESS_WS_URL = "wss://ws.okx.com:8443/ws/v5/business"
OKX_PUBLIC_WS_URL = "wss://ws.okx.com:8443/ws/v5/public"
OKX_REST_URL = "https://www.okx.com"

KNOWN_QUOTE_SUFFIXES: tuple[str, ...] = ("USDT", "USDC", "USD", "BTC", "ETH", "EUR")

TIMEFRAME_TO_CHANNEL: dict[str, str] = {
    "1m": "candle1m",
    "3m": "candle3m",
    "5m": "candle5m",
    "15m": "candle15m",
    "30m": "candle30m",
    "1h": "candle1H",
    "2h": "candle2H",
    "4h": "candle4H",
    "6h": "candle6H",
    "12h": "candle12H",
    "1d": "candle1D",
    "1w": "candle1W",
    "1m_month": "candle1M",
}

CHANNEL_TO_TIMEFRAME: dict[str, str] = {
    channel: tf for tf, channel in TIMEFRAME_TO_CHANNEL.items()
}

TIMEFRAME_TO_BAR: dict[str, str] = {
    "1m": "1m",
    "3m": "3m",
    "5m": "5m",
    "15m": "15m",
    "30m": "30m",
    "1h": "1H",
    "2h": "2H",
    "4h": "4H",
    "6h": "6H",
    "12h": "12H",
    "1d": "1D",
    "1w": "1W",
    "1m_month": "1M",
}

MarketCandleCallback = Callable[[MarketCandleEvent], Awaitable[Any]]
AdvancedEventCallback = Callable[[str, dict[str, Any], int | None, int | None], Any]
WsConnectCallable = Callable[..., Any]


class RestCandleClient(Protocol):
    async def fetch_candles(
        self,
        *,
        market_type: MarketType,
        symbol: str,
        timeframe: str,
        limit: int,
        after_ms: int | None = None,
        before_ms: int | None = None,
    ) -> list[dict[str, Any]]: ...


@dataclass(slots=True)
class SeriesState:
    market_type: MarketType
    symbol: str
    timeframe: str
    status: str = "DISCONNECTED"
    last_open_ms: int | None = None
    last_received_monotonic: float | None = None
    reconnects: int = 0
    resync_count: int = 0
    last_error: str | None = None


def okx_inst_id(market_type: MarketType | str, symbol: str) -> str:
    """Convert an internal or OKX symbol into a canonical OKX Spot or SWAP `instId`.

    Examples:
        okx_inst_id(MarketType.SPOT, "DOGEUSDT") -> "DOGE-USDT"
        okx_inst_id(MarketType.FUTURES, "DOGEUSDT") -> "DOGE-USDT-SWAP"
        okx_inst_id(MarketType.FUTURES, "BTC-USDT-SWAP") -> "BTC-USDT-SWAP"
        okx_inst_id(MarketType.SPOT, "1000PEPEUSDT") -> "1000PEPE-USDT"
    """
    mt = (
        market_type
        if isinstance(market_type, MarketType)
        else MarketType(str(market_type).strip().upper())
    )
    raw = str(symbol or "").strip().upper()
    if not raw:
        raise ValueError("symbol cannot be empty")

    if "-" in raw:
        if raw.endswith("-SWAP"):
            raw = raw[:-5]
        parts = raw.split("-")
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise ValueError(f"invalid OKX instrument symbol '{symbol}'")
        base, quote = parts[0], parts[1]
    elif raw in ASSET_MAP:
        asset = ASSET_MAP[raw]
        base, quote = asset.base.upper(), asset.quote.upper()
    else:
        base, quote = "", ""
        for suffix in KNOWN_QUOTE_SUFFIXES:
            if len(raw) > len(suffix) and raw.endswith(suffix):
                base, quote = raw[: -len(suffix)], suffix
                break
        if not base or not quote:
            raise ValueError(f"cannot resolve base/quote for symbol '{symbol}'")

    return f"{base}-{quote}-SWAP" if mt == MarketType.FUTURES else f"{base}-{quote}"


def _symbol_from_inst_id(inst_id: str) -> str:
    value = inst_id.strip().upper()
    if value.endswith("-SWAP"):
        value = value[:-5]
    return value.replace("-", "")


def _market_type_from_inst_id(inst_id: str) -> MarketType:
    return MarketType.FUTURES if inst_id.strip().upper().endswith("-SWAP") else MarketType.SPOT


def _parse_decimal(value: Any, field: str, *, positive: bool = False) -> Decimal:
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, AttributeError) as exc:
        raise ValueError(f"invalid {field}") from exc
    if not parsed.is_finite() or (positive and parsed <= 0) or (not positive and parsed < 0):
        raise ValueError(f"invalid {field}")
    return parsed


def _parse_candle_row(row: list[Any]) -> tuple[int, Candle] | None:
    """Parse and validate an OKX 9-field candle array.

    Returns `None` when the candle is an in-progress unconfirmed tick (`confirm == "0"`).
    Raises `ValueError` when the row is malformed or fails OHLC/timestamp validation.
    """
    if not isinstance(row, (list, tuple)) or len(row) < 9:
        raise ValueError("invalid candle row length")
    confirm = str(row[8]).strip()
    if confirm == "0":
        return None
    if confirm != "1":
        raise ValueError(f"invalid candle confirm flag '{confirm}'")

    open_ms = int(str(row[0]).strip())
    if open_ms <= 0:
        raise ValueError("invalid candle open_ms")

    open_price = _parse_decimal(row[1], "open", positive=True)
    high = _parse_decimal(row[2], "high", positive=True)
    low = _parse_decimal(row[3], "low", positive=True)
    close = _parse_decimal(row[4], "close", positive=True)
    volume = _parse_decimal(row[5], "volume")
    if high < max(open_price, close) or low > min(open_price, close) or high < low:
        raise ValueError("invalid OHLC geometry")
    return open_ms, Candle(
        time=open_ms,
        open=float(open_price),
        high=float(high),
        low=float(low),
        close=float(close),
        volume=float(volume),
    )


class OkxRestCandleClient:
    """Injectable REST client for confirmed OKX candles (`/api/v5/market/candles`)."""

    def __init__(
        self,
        *,
        base_url: str = OKX_REST_URL,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._client = client or httpx.AsyncClient(timeout=15.0)
        self._owns_client = client is None

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def fetch_candles(
        self,
        *,
        market_type: MarketType,
        symbol: str,
        timeframe: str,
        limit: int,
        after_ms: int | None = None,
        before_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        tf_key = timeframe.strip().lower()
        if tf_key not in TIMEFRAME_TO_BAR:
            raise ValueError(f"unsupported OKX timeframe '{timeframe}'")
        inst_id = okx_inst_id(market_type, symbol)
        params: dict[str, Any] = {
            "instId": inst_id,
            "bar": TIMEFRAME_TO_BAR[tf_key],
            "limit": min(max(int(limit), 1), 100),
        }
        if after_ms is not None:
            params["after"] = str(int(after_ms))
        if before_ms is not None:
            params["before"] = str(int(before_ms))
        response = await self._client.get(
            f"{self._base_url}/api/v5/market/candles",
            params=params,
        )
        response.raise_for_status()
        payload = response.json()
        if str(payload.get("code")) != "0":
            raise RuntimeError(
                f"OKX REST error {payload.get('code')}: {payload.get('msg', '')}"
            )
        return [{"row": row} for row in payload.get("data", [])]


class OkxPythonMarketDataClient:
    """Autonomous OKX public market-data client (Spot & SWAP) with per-series backfill."""

    def __init__(
        self,
        *,
        registry: MarketSubscriptionRegistry | None = None,
        candle_store: CandleStore | None = None,
        price_cache: PriceCache | None = None,
        advanced_cache: AdvancedMarketCache | None = None,
        advanced_event_callback: AdvancedEventCallback | None = None,
        event_callback: MarketCandleCallback | None = None,
        rest_client: RestCandleClient | None = None,
        ws_connector: WsConnectCallable | None = None,
        business_url: str = OKX_BUSINESS_WS_URL,
        public_url: str = OKX_PUBLIC_WS_URL,
        reconnect_initial_delay: float = 1.0,
        reconnect_max_delay: float = 30.0,
        heartbeat_interval: float = 20.0,
        warmup_limit: int = 100,
        candle_queue_size: int = 1024,
    ) -> None:
        self._registry = registry or MarketSubscriptionRegistry()
        self._candle_store = candle_store
        self._price_cache = price_cache or PriceCache()
        self._advanced_cache = advanced_cache or AdvancedMarketCache()
        self._advanced_event_callback = advanced_event_callback
        self._event_callback = event_callback
        self._rest = rest_client or OkxRestCandleClient()
        self._owns_rest = rest_client is None
        self._ws_connect: WsConnectCallable = ws_connector or websockets.connect
        self._business_url = business_url
        self._public_url = public_url
        self._reconnect_initial_delay = max(0.01, float(reconnect_initial_delay))
        self._reconnect_max_delay = max(
            self._reconnect_initial_delay, float(reconnect_max_delay)
        )
        self._heartbeat_interval = max(0.02, float(heartbeat_interval))
        self._warmup_limit = max(1, int(warmup_limit))
        self._candle_queue: asyncio.Queue[MarketCandleEvent] = asyncio.Queue(
            maxsize=max(1, int(candle_queue_size))
        )
        self._running = False
        self._websocket: Any | None = None
        self._ticker_websocket: Any | None = None
        self._task: asyncio.Task[None] | None = None
        self._ticker_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._candle_dispatch_task: asyncio.Task[None] | None = None
        self._callback_tasks: set[asyncio.Task[Any]] = set()
        self._lock = asyncio.Lock()
        self._public_lock = asyncio.Lock()
        self._subscribed: set[tuple[MarketType, str, str]] = set()
        self._ws_active_candle_subs: set[tuple[MarketType, str, str]] = set()
        self._ticker_instruments: set[tuple[MarketType, str]] = set()
        self._advanced_symbols: set[str] = set()
        self._ws_active_public_subs: set[tuple[tuple[str, str], ...]] = set()
        self._states: dict[tuple[MarketType, str, str], SeriesState] = {}
        self._candles_by_market: dict[MarketType, int] = {
            MarketType.SPOT: 0,
            MarketType.FUTURES: 0,
        }
        self._last_candle_received_at: dict[str, str] = {}
        self._stream_last_received_at: dict[tuple[MarketType, str], str] = {}
        self._reconnect_count = 0
        self._ticker_reconnect_count = 0
        self._heartbeat_timeouts_count = 0
        self._candles_received_count = 0
        self._rejected_candles_count = 0
        self._advanced_events_received_count = 0
        self._advanced_callback_errors_count = 0
        self._candle_events_enqueued_count = 0
        self._candle_events_processed_count = 0
        self._candle_callback_errors_count = 0
        self._last_error: str | None = None
        self._last_message_monotonic: float | None = None
        self._last_business_msg_monotonic: float | None = None
        self._last_public_msg_monotonic: float | None = None

    @property
    def is_running(self) -> bool:
        return self._running

    @property
    def is_connected(self) -> bool:
        return self._websocket is not None

    @property
    def is_public_connected(self) -> bool:
        return self._ticker_websocket is not None

    @property
    def reconnect_count(self) -> int:
        return self._reconnect_count

    @property
    def ticker_reconnect_count(self) -> int:
        return self._ticker_reconnect_count

    @property
    def heartbeat_timeouts_count(self) -> int:
        return self._heartbeat_timeouts_count

    @property
    def candles_received_count(self) -> int:
        return self._candles_received_count

    @property
    def last_error(self) -> str | None:
        return self._last_error

    @property
    def price_cache(self) -> PriceCache:
        return self._price_cache

    @property
    def advanced_cache(self) -> AdvancedMarketCache:
        return self._advanced_cache

    def set_event_callback(self, callback: MarketCandleCallback) -> None:
        self._event_callback = callback

    def set_registry(self, registry: MarketSubscriptionRegistry) -> None:
        self._registry = registry

    def set_advanced_event_callback(self, callback: AdvancedEventCallback | None) -> None:
        self._advanced_event_callback = callback

    def is_series_healthy(self, market_type: Any, symbol: str, timeframe: str) -> bool:
        key = self._key(market_type, symbol, timeframe)
        return self._states.get(key, SeriesState(*key)).status == "HEALTHY"

    def get_series_state(self, market_type: Any, symbol: str, timeframe: str) -> dict[str, Any]:
        state = self._states.get(self._key(market_type, symbol, timeframe))
        return asdict(state) if state is not None else {"status": "DISCONNECTED"}

    @staticmethod
    def _key(market_type: Any, symbol: str, timeframe: str) -> tuple[MarketType, str, str]:
        mt = (
            market_type
            if isinstance(market_type, MarketType)
            else MarketType(str(market_type).strip().upper())
        )
        return mt, _symbol_from_inst_id(symbol), timeframe.strip().lower()

    @staticmethod
    def _inst_id(market_type: MarketType, symbol: str) -> str:
        return okx_inst_id(market_type, symbol)

    def _desired(self) -> set[tuple[MarketType, str, str]]:
        return {
            (sub.market_type, _symbol_from_inst_id(sub.symbol), sub.timeframe.lower())
            for sub in self._registry.get_required_subscriptions()
        }

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._candle_dispatch_task = asyncio.create_task(
            self._candle_dispatch_loop(),
            name="OkxPythonCandleDispatch",
        )
        self._task = asyncio.create_task(
            self._connection_loop(),
            name="OkxPythonMarketDataClient",
        )
        self._ticker_task = asyncio.create_task(
            self._ticker_loop(),
            name="OkxPythonTickerClient",
        )
        self._heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(),
            name="OkxPythonMarketDataHeartbeat",
        )

    async def stop(self) -> None:
        self._running = False
        for websocket in (self._websocket, self._ticker_websocket):
            if websocket is not None:
                try:
                    await websocket.close()
                except Exception:
                    pass
        try:
            await asyncio.wait_for(self._candle_queue.join(), timeout=3.0)
        except asyncio.TimeoutError:
            self._last_error = "Timed out while draining OKX candle callback queue"
        tasks = [
            t
            for t in (
                self._task,
                self._ticker_task,
                self._heartbeat_task,
                self._candle_dispatch_task,
            )
            if t is not None
        ]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if self._callback_tasks:
            await asyncio.gather(*list(self._callback_tasks), return_exceptions=True)
        self._task = self._ticker_task = self._heartbeat_task = self._candle_dispatch_task = None
        self._websocket = None
        self._ticker_websocket = None
        self._ws_active_candle_subs.clear()
        self._ws_active_public_subs.clear()
        for state in self._states.values():
            state.status = "DISCONNECTED"
        if self._owns_rest and hasattr(self._rest, "close"):
            await self._rest.close()  # type: ignore[attr-defined]

    async def sync_subscriptions(self) -> None:
        to_warmup: list[tuple[MarketType, str, str]] = []
        async with self._lock:
            desired = self._desired()
            added_logical = desired - self._subscribed
            for key in added_logical:
                self._states.setdefault(key, SeriesState(*key)).status = "RESYNC_REQUIRED"
            self._subscribed = set(desired)
            if self._websocket is not None:
                await self._apply_candle_subscription_delta(desired)
                to_warmup = [
                    key
                    for key in sorted(desired)
                    if self._states.setdefault(key, SeriesState(*key)).status != "HEALTHY"
                ]
        for key in to_warmup:
            await self._warmup_series(key)

        # Keep ticker subscriptions aligned with active registry instruments
        desired_tickers = {(mt, sym) for mt, sym, _ in self._subscribed}
        if desired_tickers - self._ticker_instruments:
            self._ticker_instruments.update(desired_tickers)
            await self._send_public_subscriptions()

    async def add_subscriptions(self, specs: list[dict[str, Any]]) -> None:
        """Add missing candle series dynamically without dropping registry subscriptions."""
        additions: set[tuple[MarketType, str, str]] = set()
        new_tickers: set[tuple[MarketType, str]] = set()
        for spec in specs:
            mt = MarketType(str(spec.get("market_type", "")).strip().upper())
            symbol = _symbol_from_inst_id(str(spec.get("symbol", "")))
            if symbol:
                new_tickers.add((mt, symbol))
            for timeframe in spec.get("timeframes", []):
                tf = str(timeframe).strip().lower()
                if symbol and tf in TIMEFRAME_TO_CHANNEL:
                    additions.add((mt, symbol, tf))

        async with self._lock:
            new_keys = additions - self._subscribed
            for key in new_keys:
                self._states.setdefault(key, SeriesState(*key)).status = "RESYNC_REQUIRED"
            self._subscribed.update(new_keys)
            if self._websocket is not None:
                await self._apply_candle_subscription_delta(self._subscribed)

        if new_tickers - self._ticker_instruments:
            self._ticker_instruments.update(new_tickers)
            await self._send_public_subscriptions()

        for key in sorted(additions):
            if self._states.setdefault(key, SeriesState(*key)).status != "HEALTHY":
                await self._warmup_series(key)

    async def _apply_candle_subscription_delta(
        self, desired: set[tuple[MarketType, str, str]]
    ) -> None:
        websocket = self._websocket
        if websocket is None:
            return
        to_unsub = self._ws_active_candle_subs - desired
        to_sub = desired - self._ws_active_candle_subs
        if to_unsub:
            await websocket.send(
                json.dumps(
                    {
                        "op": "unsubscribe",
                        "args": [
                            {
                                "channel": TIMEFRAME_TO_CHANNEL[tf],
                                "instId": self._inst_id(mt, symbol),
                            }
                            for mt, symbol, tf in sorted(to_unsub)
                        ],
                    }
                )
            )
            self._ws_active_candle_subs -= to_unsub
        if to_sub:
            await websocket.send(
                json.dumps(
                    {
                        "op": "subscribe",
                        "args": [
                            {
                                "channel": TIMEFRAME_TO_CHANNEL[tf],
                                "instId": self._inst_id(mt, symbol),
                            }
                            for mt, symbol, tf in sorted(to_sub)
                        ],
                    }
                )
            )
            self._ws_active_candle_subs |= to_sub

    async def sync_ticker_subscriptions(self, instruments: list[dict[str, str]]) -> None:
        self._ticker_instruments = {
            (
                MarketType(str(item["market_type"]).strip().upper()),
                _symbol_from_inst_id(str(item["symbol"])),
            )
            for item in instruments
            if str(item.get("symbol", "")).strip()
        }
        await self._send_public_subscriptions()

    async def sync_advanced_subscriptions(self, symbols: list[str]) -> None:
        self._advanced_symbols = {
            _symbol_from_inst_id(str(symbol))
            for symbol in symbols
            if str(symbol).strip()
        }
        await self._send_public_subscriptions()

    def _desired_public_args(self) -> set[tuple[tuple[str, str], ...]]:
        desired: set[tuple[tuple[str, str], ...]] = set()
        for mt, symbol in sorted(self._ticker_instruments):
            arg = {"channel": "tickers", "instId": self._inst_id(mt, symbol)}
            desired.add(tuple(sorted(arg.items())))
        for symbol in sorted(self._advanced_symbols):
            inst_id = self._inst_id(MarketType.FUTURES, symbol)
            for ch in ("open-interest", "funding-rate"):
                arg = {"channel": ch, "instId": inst_id}
                desired.add(tuple(sorted(arg.items())))
        if self._advanced_symbols:
            desired.add(tuple(sorted({"channel": "liquidation-orders", "instType": "SWAP"}.items())))
        return desired

    async def _send_public_subscriptions(self) -> None:
        async with self._public_lock:
            websocket = self._ticker_websocket
            if websocket is None:
                return
            desired = self._desired_public_args()
            to_unsub = self._ws_active_public_subs - desired
            to_sub = desired - self._ws_active_public_subs
            if to_unsub:
                await websocket.send(
                    json.dumps(
                        {
                            "op": "unsubscribe",
                            "args": [dict(items) for items in sorted(to_unsub)],
                        }
                    )
                )
                self._ws_active_public_subs -= to_unsub
            if to_sub:
                await websocket.send(
                    json.dumps(
                        {
                            "op": "subscribe",
                            "args": [dict(items) for items in sorted(to_sub)],
                        }
                    )
                )
                self._ws_active_public_subs |= to_sub

    async def request_ticker_refresh(self, *args: Any, **kwargs: Any) -> bool:
        market_type = kwargs.get("market_type", args[0] if args else MarketType.FUTURES)
        raw_symbol = str(kwargs.get("symbol", args[1] if len(args) > 1 else ""))
        symbol = _symbol_from_inst_id(raw_symbol)
        timeout = float(kwargs.get("timeout", 3.0))
        mt = (
            market_type
            if isinstance(market_type, MarketType)
            else MarketType(str(market_type).strip().upper())
        )
        if symbol and (mt, symbol) not in self._ticker_instruments:
            self._ticker_instruments.add((mt, symbol))
            await self._send_public_subscriptions()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._price_cache.is_fresh(symbol, mt):
                return True
            await asyncio.sleep(0.05)
        return self._price_cache.is_fresh(symbol, mt)

    def _open_ws(self, url: str) -> Any:
        if self._ws_connect is websockets.connect:
            return self._ws_connect(
                url,
                ping_interval=None,
                open_timeout=10.0,
                close_timeout=5.0,
            )
        return self._ws_connect(url, ping_interval=None)

    async def _connection_loop(self) -> None:
        delay = self._reconnect_initial_delay
        while self._running:
            try:
                async with self._open_ws(self._business_url) as websocket:
                    self._websocket = websocket
                    now_mono = time.monotonic()
                    self._last_business_msg_monotonic = now_mono
                    self._last_message_monotonic = now_mono
                    self._ws_active_candle_subs.clear()
                    delay = self._reconnect_initial_delay
                    async with self._lock:
                        desired = self._desired() | self._subscribed
                        self._subscribed = set(desired)
                        for key in self._subscribed:
                            self._states.setdefault(key, SeriesState(*key)).status = "RESYNC_REQUIRED"
                        await self._apply_candle_subscription_delta(self._subscribed)
                        keys_to_warmup = sorted(self._subscribed)
                    for key in keys_to_warmup:
                        await self._warmup_series(key)
                    async for raw in websocket:
                        await self._process_message(raw)
                if self._running:
                    self._reconnect_count += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._reconnect_count += 1
                self._last_error = str(exc)
                for state in self._states.values():
                    state.reconnects += 1
                    state.last_error = str(exc)
                logger.warning("OKX Python business WebSocket interrompu: %s", exc)
            finally:
                self._websocket = None
                self._ws_active_candle_subs.clear()
                for state in self._states.values():
                    if state.status == "HEALTHY":
                        state.status = "DISCONNECTED"
            if self._running:
                await asyncio.sleep(delay)
                delay = min(delay * 2.0, self._reconnect_max_delay)

    async def _ticker_loop(self) -> None:
        delay = self._reconnect_initial_delay
        while self._running:
            try:
                async with self._open_ws(self._public_url) as websocket:
                    self._ticker_websocket = websocket
                    now_mono = time.monotonic()
                    self._last_public_msg_monotonic = now_mono
                    self._last_message_monotonic = now_mono
                    self._ws_active_public_subs.clear()
                    delay = self._reconnect_initial_delay
                    await self._send_public_subscriptions()
                    async for raw in websocket:
                        await self._process_ticker_message(raw)
                if self._running:
                    self._ticker_reconnect_count += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._ticker_reconnect_count += 1
                self._last_error = str(exc)
                logger.warning("OKX Python public WebSocket interrompu: %s", exc)
            finally:
                self._ticker_websocket = None
                self._ws_active_public_subs.clear()
            if self._running:
                await asyncio.sleep(delay)
                delay = min(delay * 2.0, self._reconnect_max_delay)

    async def _probe_websocket(self, websocket: Any, label: str, last_msg_mono: float | None) -> None:
        timeout = max(0.05, min(self._heartbeat_interval * 2.0, 10.0))
        try:
            ping_fn = getattr(websocket, "ping", None)
            if callable(ping_fn):
                pong_waiter = await ping_fn()
                if inspect.isawaitable(pong_waiter):
                    await asyncio.wait_for(pong_waiter, timeout=timeout)
                    return
            # Fallback to OKX application-level text ping/pong
            before_probe = last_msg_mono
            await websocket.send("ping")
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                current_mono = (
                    self._last_business_msg_monotonic
                    if label == "candle"
                    else self._last_public_msg_monotonic
                )
                if current_mono is not None and current_mono != before_probe:
                    return
                await asyncio.sleep(min(0.02, timeout / 4.0))
            raise asyncio.TimeoutError(f"OKX {label} WebSocket pong timeout")
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            self._heartbeat_timeouts_count += 1
            self._last_error = f"OKX {label} WebSocket heartbeat timeout"
            try:
                await websocket.close()
            except Exception:
                pass
        except Exception as exc:
            self._last_error = str(exc)

    async def _heartbeat_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self._heartbeat_interval)
            if not self._running:
                break
            probes: list[Awaitable[None]] = []
            if self._websocket is not None:
                probes.append(
                    self._probe_websocket(
                        self._websocket, "candle", self._last_business_msg_monotonic
                    )
                )
            if self._ticker_websocket is not None:
                probes.append(
                    self._probe_websocket(
                        self._ticker_websocket, "public", self._last_public_msg_monotonic
                    )
                )
            if probes:
                await asyncio.gather(*probes, return_exceptions=True)

    @staticmethod
    def _decode_raw_text(raw: str | bytes) -> str:
        if isinstance(raw, bytes):
            return raw.decode("utf-8", errors="replace").strip()
        return str(raw).strip()

    @staticmethod
    def _opt_val(value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, str) and not value.strip():
            return None
        return value

    async def _process_ticker_message(self, raw: str | bytes) -> None:
        now_mono = time.monotonic()
        self._last_public_msg_monotonic = now_mono
        self._last_message_monotonic = now_mono
        text = self._decode_raw_text(raw)
        if not text or text.lower() == "pong":
            return
        try:
            payload = json.loads(text)
            if not isinstance(payload, dict):
                return
            if payload.get("event") in {"subscribe", "unsubscribe", "error"}:
                if payload.get("event") == "error":
                    self._last_error = str(payload)
                return
            arg = payload.get("arg") or {}
            channel = str(arg.get("channel") or "")
            if channel in {"open-interest", "funding-rate", "liquidation-orders"}:
                await self._process_advanced_message(
                    channel,
                    arg,
                    payload.get("data", []),
                    received_ts_ms=int(time.time() * 1000),
                )
                return
            if channel != "tickers":
                return
            received_ms = int(time.time() * 1000)
            for item in payload.get("data", []):
                inst_id = str(item.get("instId") or arg.get("instId") or "").strip().upper()
                if not inst_id:
                    continue
                mt = _market_type_from_inst_id(inst_id)
                symbol = _symbol_from_inst_id(inst_id)
                exchange_ms = int(item.get("ts") or received_ms)
                self._price_cache.update_from_ticker(
                    {
                        "symbol": symbol,
                        "market_type": mt.value,
                        "instrument_id": inst_id,
                        "last": self._opt_val(item.get("last")),
                        "bid_px": self._opt_val(item.get("bidPx")),
                        "ask_px": self._opt_val(item.get("askPx")),
                        "bid_sz": self._opt_val(item.get("bidSz")),
                        "ask_sz": self._opt_val(item.get("askSz")),
                    },
                    exchange_ts_ms=exchange_ms,
                    received_ts_ms=received_ms,
                )
        except (TypeError, ValueError, json.JSONDecodeError):
            logger.warning("Message public/ticker OKX invalide ignoré")

    async def _process_advanced_message(
        self,
        channel: str,
        arg: dict[str, Any],
        rows: list[dict[str, Any]],
        *,
        received_ts_ms: int,
    ) -> None:
        for row in rows:
            if not isinstance(row, dict):
                continue
            inst_id = str(row.get("instId") or arg.get("instId") or "").strip().upper()
            if not inst_id or not inst_id.endswith("-SWAP"):
                continue
            symbol = _symbol_from_inst_id(inst_id)
            if self._advanced_symbols and symbol not in self._advanced_symbols:
                continue
            market_type = MarketType.FUTURES
            if channel == "open-interest":
                try:
                    exchange_ts = int(row.get("ts"))
                    payload = {
                        "symbol": symbol,
                        "market_type": market_type.value,
                        "instrument_id": inst_id,
                        "oi_contracts": self._opt_val(row.get("oi")),
                        "oi_ccy": self._opt_val(row.get("oiCcy")),
                        "oi_usd": self._opt_val(row.get("oiUsd")),
                        "exchange_ts_ms": exchange_ts,
                        "received_ts_ms": received_ts_ms,
                    }
                except (TypeError, ValueError):
                    continue
                accepted, _ = self._advanced_cache.update_open_interest(
                    payload, exchange_ts_ms=exchange_ts, received_ts_ms=received_ts_ms
                )
                event_type = "OpenInterestUpdated"
            elif channel == "funding-rate":
                try:
                    funding_time = int(row.get("fundingTime"))
                    exchange_ts = int(row.get("ts") or funding_time)
                    payload = {
                        "symbol": symbol,
                        "market_type": market_type.value,
                        "instrument_id": inst_id,
                        "funding_rate": self._opt_val(row.get("fundingRate")),
                        "next_funding_rate": self._opt_val(row.get("nextFundingRate")),
                        "funding_time_ms": funding_time,
                        "next_funding_time_ms": self._opt_val(row.get("nextFundingTime")),
                        "min_funding_rate": self._opt_val(row.get("minFundingRate")),
                        "max_funding_rate": self._opt_val(row.get("maxFundingRate")),
                        "interest_rate": self._opt_val(row.get("interestRate")),
                        "method": self._opt_val(row.get("method")),
                        "exchange_ts_ms": exchange_ts,
                        "received_ts_ms": received_ts_ms,
                    }
                except (TypeError, ValueError):
                    continue
                accepted, _ = self._advanced_cache.update_funding_rate(
                    payload, exchange_ts_ms=exchange_ts, received_ts_ms=received_ts_ms
                )
                event_type = "FundingRateUpdated"
            else:
                details = row.get("details") if isinstance(row.get("details"), list) else [row]
                for detail in details:
                    if not isinstance(detail, dict):
                        continue
                    try:
                        exchange_ts = int(detail.get("ts"))
                        payload = {
                            "symbol": symbol,
                            "market_type": market_type.value,
                            "instrument_id": inst_id,
                            "side": str(detail.get("side") or "").lower(),
                            "pos_side": self._opt_val(detail.get("posSide")),
                            "bankruptcy_price": self._opt_val(detail.get("bkPx")),
                            "size": self._opt_val(detail.get("sz")),
                            "bankruptcy_loss": self._opt_val(detail.get("bkLoss")),
                            "exchange_ts_ms": exchange_ts,
                            "received_ts_ms": received_ts_ms,
                        }
                    except (TypeError, ValueError):
                        continue
                    accepted, _ = self._advanced_cache.add_liquidation(
                        payload, exchange_ts_ms=exchange_ts, received_ts_ms=received_ts_ms
                    )
                    if accepted:
                        self._emit_advanced(
                            event_type="LiquidationOccurred",
                            payload=payload,
                            exchange_ts=exchange_ts,
                            received_ts=received_ts_ms,
                        )
                continue
            if accepted:
                self._emit_advanced(
                    event_type=event_type,
                    payload=payload,
                    exchange_ts=exchange_ts,
                    received_ts=received_ts_ms,
                )

    def _emit_advanced(
        self,
        *,
        event_type: str,
        payload: dict[str, Any],
        exchange_ts: int,
        received_ts: int,
    ) -> None:
        callback = self._advanced_event_callback
        if callback is None:
            return
        self._advanced_events_received_count += 1
        try:
            result = callback(event_type, payload, exchange_ts, received_ts)
        except Exception as exc:
            self._advanced_callback_errors_count += 1
            self._last_error = str(exc)
            logger.exception("Callback synchrone de données avancées OKX en erreur")
            return
        if inspect.isawaitable(result):
            task = asyncio.create_task(
                self._run_advanced_callback(result),
                name="OkxPythonAdvancedCallback",
            )
            self._callback_tasks.add(task)
            task.add_done_callback(self._callback_tasks.discard)

    async def _run_advanced_callback(self, result: Awaitable[Any]) -> None:
        try:
            await result
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._advanced_callback_errors_count += 1
            self._last_error = str(exc)
            logger.exception("Callback asynchrone de données avancées OKX en erreur")

    async def _fetch_backfill_rows(
        self,
        *,
        market_type: MarketType,
        symbol: str,
        timeframe: str,
        limit: int,
        after_ms: int | None = None,
        before_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        sig = inspect.signature(self._rest.fetch_candles)
        kwargs: dict[str, Any] = {
            "market_type": market_type,
            "symbol": symbol,
            "timeframe": timeframe,
            "limit": limit,
        }
        if after_ms is not None and "after_ms" in sig.parameters:
            kwargs["after_ms"] = after_ms
        if before_ms is not None and "before_ms" in sig.parameters:
            kwargs["before_ms"] = before_ms
        return await self._rest.fetch_candles(**kwargs)

    @staticmethod
    def _sort_rest_rows(rows: list[dict[str, Any]]) -> list[list[Any]]:
        valid_rows: list[tuple[int, list[Any]]] = []
        for item in rows:
            raw_row = item.get("row") if isinstance(item, dict) else None
            if isinstance(raw_row, (list, tuple)) and raw_row:
                try:
                    ts = int(str(raw_row[0]).strip())
                except (TypeError, ValueError):
                    continue
                valid_rows.append((ts, list(raw_row)))
        valid_rows.sort(key=lambda pair: pair[0])
        return [r for _, r in valid_rows]

    async def _warmup_series(self, key: tuple[MarketType, str, str]) -> None:
        state = self._states.setdefault(key, SeriesState(*key))
        state.status = "RESYNCING"
        try:
            rows = await self._fetch_backfill_rows(
                market_type=key[0],
                symbol=key[1],
                timeframe=key[2],
                limit=self._warmup_limit,
            )
            for raw_row in self._sort_rest_rows(rows):
                await self._publish_row(key, raw_row, is_backfill=True)
            state.status = "HEALTHY"
            state.last_error = None
        except Exception as exc:
            state.status = "STALE"
            state.last_error = str(exc)
            logger.warning("OKX warmup échoué pour %s: %s", key, exc)

    async def _process_message(self, raw: str | bytes) -> None:
        now_mono = time.monotonic()
        self._last_business_msg_monotonic = now_mono
        self._last_message_monotonic = now_mono
        text = self._decode_raw_text(raw)
        if not text or text.lower() == "pong":
            return
        try:
            payload = json.loads(text)
        except (TypeError, json.JSONDecodeError):
            logger.warning("Message bougie OKX invalide ignoré")
            return
        if not isinstance(payload, dict):
            return
        if payload.get("event") in {"subscribe", "unsubscribe", "error"}:
            if payload.get("event") == "error":
                self._last_error = str(payload)
            return
        arg = payload.get("arg") or {}
        channel = str(arg.get("channel", ""))
        timeframe = CHANNEL_TO_TIMEFRAME.get(channel)
        if timeframe is None:
            return
        inst_id = str(arg.get("instId", "")).strip().upper()
        if not inst_id:
            return
        mt = _market_type_from_inst_id(inst_id)
        symbol = _symbol_from_inst_id(inst_id)
        key = self._key(mt, symbol, timeframe)
        for row in payload.get("data", []):
            await self._publish_row(key, row, is_backfill=False)

    async def _candle_dispatch_loop(self) -> None:
        while self._running or not self._candle_queue.empty():
            event = await self._candle_queue.get()
            try:
                if self._event_callback is not None:
                    await self._event_callback(event)
                    self._candle_events_processed_count += 1
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._candle_callback_errors_count += 1
                self._last_error = str(exc)
                logger.exception("Callback de bougie OKX en erreur")
            finally:
                self._candle_queue.task_done()

    async def _publish_row(
        self,
        key: tuple[MarketType, str, str],
        row: list[Any],
        *,
        is_backfill: bool,
    ) -> None:
        try:
            parsed = _parse_candle_row(row)
        except (TypeError, ValueError, IndexError) as exc:
            self._rejected_candles_count += 1
            logger.warning("Bougie OKX rejetée (%s): %s", key, exc)
            return
        if parsed is None:
            # In-progress unconfirmed tick (`confirm == "0"`): ignore silently
            return

        open_ms, candle = parsed
        state = self._states.setdefault(key, SeriesState(*key))

        # Gap detection & REST recovery on live closed candles
        if not is_backfill and state.last_open_ms is not None:
            prev_open_ms = state.last_open_ms
            expected = prev_open_ms + self._timeframe_ms(key[2])
            if open_ms > expected:
                state.status = "RESYNCING"
                state.resync_count += 1
                try:
                    # On OKX V5 `/api/v5/market/candles`:
                    # `after` returns candles strictly older than `open_ms` (ts < open_ms),
                    # `before` returns candles strictly newer than `prev_open_ms` (ts > prev_open_ms).
                    rows = await self._fetch_backfill_rows(
                        market_type=key[0],
                        symbol=key[1],
                        timeframe=key[2],
                        limit=100,
                        after_ms=open_ms,
                        before_ms=prev_open_ms,
                    )
                    for backfill_row in self._sort_rest_rows(rows):
                        bf_ts = int(str(backfill_row[0]).strip())
                        if prev_open_ms < bf_ts < open_ms:
                            await self._publish_row(key, backfill_row, is_backfill=True)
                    state.status = "HEALTHY"
                    state.last_error = None
                except Exception as exc:
                    state.status = "STALE"
                    state.last_error = str(exc)
                    self._last_error = str(exc)
                    logger.warning("OKX gap backfill échoué pour %s: %s", key, exc)
                    return

        # Strict deduplication and monotonic chronological ordering
        if state.last_open_ms is not None and open_ms <= state.last_open_ms:
            return

        state.last_open_ms = open_ms
        state.last_received_monotonic = time.monotonic()
        self._candles_received_count += 1
        self._candles_by_market[key[0]] = self._candles_by_market.get(key[0], 0) + 1

        now_utc = datetime.now(timezone.utc)
        canonical_stream = f"{key[0].value}:{self._inst_id(key[0], key[1])}:{key[2]}"
        legacy_stream = f"{key[1].lower()}@kline_{key[2]}"
        self._last_candle_received_at[canonical_stream] = now_utc.strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        self._stream_last_received_at[(key[0], legacy_stream)] = now_utc.strftime(
            "%H:%M:%S UTC"
        )

        if not is_backfill:
            state.status = "HEALTHY"

        if self._candle_store is not None:
            self._candle_store.add_candle(key[1], key[2], candle, key[0])

        if self._event_callback is not None:
            event = MarketCandleEvent(key[0], key[1], key[2], candle, True, is_backfill)
            if self._running and self._candle_dispatch_task is not None:
                await self._candle_queue.put(event)
                self._candle_events_enqueued_count += 1
            else:
                await self._event_callback(event)
                self._candle_events_processed_count += 1

    @staticmethod
    def _timeframe_ms(timeframe: str) -> int:
        units = {"m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}
        if timeframe == "1m_month":
            return 31 * 86_400_000
        return int(timeframe[:-1]) * units[timeframe[-1]]

    def subscribed_streams_for_market(self, market_type: MarketType) -> list[str]:
        active = self._subscribed | self._desired()
        return sorted(
            f"{symbol.lower()}@kline_{tf}"
            for mt, symbol, tf in active
            if mt == market_type
        )

    def last_candle_received_for_market(self, market_type: MarketType) -> dict[str, str]:
        return {
            stream: ts
            for (mt, stream), ts in self._stream_last_received_at.items()
            if mt == market_type
        }

    def candles_count_for_market(self, market_type: MarketType) -> int:
        return self._candles_by_market.get(market_type, 0)

    def get_metrics(self) -> dict[str, Any]:
        active_subs = sorted(self._subscribed | self._desired())
        canonical_streams = tuple(
            f"{mt.value}:{self._inst_id(mt, symbol)}:{tf}"
            for mt, symbol, tf in active_subs
        )
        return {
            "provider": "OKX_PYTHON",
            "connected": self.is_connected,
            "public_connected": self.is_public_connected,
            "running": self._running,
            "subscribed_streams_count": len(canonical_streams),
            "subscribed_streams": canonical_streams,
            "last_candle_received_at": dict(self._last_candle_received_at),
            "candles_received_count": self._candles_received_count,
            "reconnect_count": self._reconnect_count,
            "ticker_reconnect_count": self._ticker_reconnect_count,
            "heartbeat_timeouts_count": self._heartbeat_timeouts_count,
            "overflow_count": 0,
            "rejected_candles_count": self._rejected_candles_count,
            "advanced_events_received_count": self._advanced_events_received_count,
            "advanced_callback_errors_count": self._advanced_callback_errors_count,
            "candle_queue_depth": self._candle_queue.qsize(),
            "candle_queue_capacity": self._candle_queue.maxsize,
            "candle_events_enqueued_count": self._candle_events_enqueued_count,
            "candle_events_processed_count": self._candle_events_processed_count,
            "candle_callback_errors_count": self._candle_callback_errors_count,
            "last_message_age_sec": (
                None
                if self._last_message_monotonic is None
                else max(0.0, time.monotonic() - self._last_message_monotonic)
            ),
            "last_error": self._last_error,
            "advanced_symbols_count": len(self._advanced_symbols),
            "advanced_cache": {
                "open_interest": len(self._advanced_cache._open_interest),
                "funding_rate": len(self._advanced_cache._funding_rate),
                "liquidation_series": len(self._advanced_cache._liquidations),
            },
            "series": {
                f"{mt.value}:{symbol}:{tf}": asdict(state)
                for (mt, symbol, tf), state in self._states.items()
            },
        }


class OkxPythonWsAdapter:
    """Per-market-type (SPOT / FUTURES) view consumed by Telegram & Monitoring."""

    def __init__(self, client: OkxPythonMarketDataClient, market_type: MarketType) -> None:
        self._client = client
        self._market_type = market_type

    @property
    def market_type(self) -> MarketType:
        return self._market_type

    @property
    def is_running(self) -> bool:
        return self._client.is_running

    @property
    def is_connected(self) -> bool:
        return self._client.is_connected

    @property
    def candles_received_count(self) -> int:
        return self._client.candles_count_for_market(self._market_type)

    @property
    def reconnect_count(self) -> int:
        return self._client.reconnect_count

    @property
    def last_error(self) -> str | None:
        return self._client.last_error

    @property
    def last_candle_received_at(self) -> dict[str, str]:
        return self._client.last_candle_received_for_market(self._market_type)

    def subscribed_streams(self) -> list[str]:
        return self._client.subscribed_streams_for_market(self._market_type)

    def streams(self) -> list[str]:
        return self._client.subscribed_streams_for_market(self._market_type)

    def get_stream_status(self, stream_name: str) -> tuple[str, str | None]:
        normalized = str(stream_name or "").strip().lower()
        if not self.is_connected:
            return "DISCONNECTED", None
        last_map = self.last_candle_received_at
        if normalized in last_map:
            return "OK", last_map[normalized]
        if normalized in set(self.subscribed_streams()):
            return "PENDING", None
        return "PENDING", None

    async def sync_subscriptions(self) -> None:
        await self._client.sync_subscriptions()

    async def run(self) -> None:
        await self._client.start()
        if self._client._task is not None:
            await self._client._task

    async def stop(self) -> None:
        await self._client.stop()

    def get_metrics(self) -> dict[str, Any]:
        base = dict(self._client.get_metrics())
        base["candles_received_count"] = self.candles_received_count
        base["subscribed_streams"] = tuple(self.subscribed_streams())
        base["subscribed_streams_count"] = len(base["subscribed_streams"])
        base["last_candle_received_at"] = self.last_candle_received_at
        return base
