"""
market/price_cache.py

Cache central des prix Ticker (Lot C1), alimenté en mode OKX_PYTHON par `OkxPythonMarketDataClient`.
Garantit :
- Indexation unique par `(market_type, symbol)`.
- Rejet des prix invalides (<= 0, NaN, Inf) et timestamps invalides (<= 0).
- Monotonie stricte sur `exchange_ts_ms` (un prix plus ancien ne remplace jamais un prix plus récent).
- Vérification de fraîcheur basée sur l'horodatage de réception / `is_stale`.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import Any


def _normalize_market_type(market_type: Any) -> str:
    raw = market_type.value if hasattr(market_type, "value") else str(market_type)
    upper = raw.strip().upper()
    if upper == "SWAP":
        return "FUTURES"
    return upper


def _now_ms() -> int:
    return int(time.time() * 1000)


@dataclass(slots=True, frozen=True)
class PriceEntry:
    """Entrée normalisée d'un ticker dans `PriceCache`."""

    market_type: str
    symbol: str
    instrument_id: str
    last: float
    bid_px: float | None
    ask_px: float | None
    bid_sz: float | None
    ask_sz: float | None
    exchange_ts_ms: int
    received_ts_ms: int
    is_stale: bool = False


class PriceCache:
    """
    Cache centralisé des prix spot/futures alimenté par les événements `TickerUpdated`.
    """

    def __init__(self, default_max_age_ms: int = 15_000) -> None:
        self._default_max_age_ms = max(1, int(default_max_age_ms))
        self._entries: dict[tuple[str, str], PriceEntry] = {}

    @staticmethod
    def _parse_valid_float(value: Any) -> float | None:
        if value is None:
            return None
        try:
            f = float(value)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(f) or f <= 0.0:
            return None
        return f

    @staticmethod
    def _parse_optional_float(value: Any) -> float | None:
        if value is None:
            return None
        try:
            f = float(value)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(f):
            return None
        return f

    def update_from_ticker(
        self,
        payload: dict[str, Any],
        *,
        exchange_ts_ms: int | None = None,
        received_ts_ms: int | None = None,
    ) -> tuple[bool, PriceEntry | None]:
        """
        Met à jour le cache à partir d'un payload `TickerUpdated` (ou enveloppe associée).
        Retourne `(accepted, current_entry)`.
        """
        symbol = str(payload.get("symbol") or "").strip().upper()
        if not symbol:
            return False, None

        market_type = _normalize_market_type(payload.get("market_type") or "FUTURES")
        last = self._parse_valid_float(payload.get("last"))
        if last is None:
            return False, self._entries.get((market_type, symbol))

        raw_ex_ts = exchange_ts_ms if exchange_ts_ms is not None else payload.get("exchange_ts_ms")
        try:
            ex_ts = int(raw_ex_ts) if raw_ex_ts is not None else 0
        except (TypeError, ValueError):
            ex_ts = 0
        if ex_ts <= 0:
            return False, self._entries.get((market_type, symbol))

        raw_rx_ts = received_ts_ms if received_ts_ms is not None else payload.get("received_ts_ms")
        try:
            rx_ts = int(raw_rx_ts) if raw_rx_ts is not None else _now_ms()
        except (TypeError, ValueError):
            rx_ts = _now_ms()
        if rx_ts <= 0:
            rx_ts = _now_ms()

        key = (market_type, symbol)
        existing = self._entries.get(key)
        if existing is not None and ex_ts <= existing.exchange_ts_ms:
            return False, existing

        entry = PriceEntry(
            market_type=market_type,
            symbol=symbol,
            instrument_id=str(payload.get("instrument_id") or ""),
            last=last,
            bid_px=self._parse_optional_float(payload.get("bid_px")),
            ask_px=self._parse_optional_float(payload.get("ask_px")),
            bid_sz=self._parse_optional_float(payload.get("bid_sz")),
            ask_sz=self._parse_optional_float(payload.get("ask_sz")),
            exchange_ts_ms=ex_ts,
            received_ts_ms=rx_ts,
            is_stale=bool(payload.get("is_stale", False)),
        )
        self._entries[key] = entry
        return True, entry

    def is_fresh(
        self,
        symbol: str,
        market_type: Any = "FUTURES",
        *,
        max_age_ms: int | None = None,
        now_ms: int | None = None,
    ) -> bool:
        """Indique si le prix en cache existe, n'est pas marqué `is_stale` et respecte `max_age_ms`."""
        key = (_normalize_market_type(market_type), symbol.strip().upper())
        entry = self._entries.get(key)
        if entry is None or entry.is_stale:
            return False
        limit_ms = self._default_max_age_ms if max_age_ms is None else max(1, int(max_age_ms))
        current_ms = _now_ms() if now_ms is None else int(now_ms)
        age_ms = current_ms - entry.received_ts_ms
        return age_ms <= limit_ms

    def get_price(
        self,
        symbol: str,
        market_type: Any = "FUTURES",
        *,
        max_age_ms: int | None = None,
        now_ms: int | None = None,
    ) -> PriceEntry | None:
        """
        Retourne l'entrée `PriceEntry` pour `(market_type, symbol)`.
        Si `max_age_ms` est fourni (ou `require_fresh`), retourne `None` si le prix est absent ou périmé.
        """
        key = (_normalize_market_type(market_type), symbol.strip().upper())
        entry = self._entries.get(key)
        if entry is None:
            return None
        if max_age_ms is not None and not self.is_fresh(
            symbol, market_type, max_age_ms=max_age_ms, now_ms=now_ms
        ):
            return None
        return entry

    def clear(self) -> None:
        self._entries.clear()
