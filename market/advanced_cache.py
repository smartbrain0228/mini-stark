"""
market/advanced_cache.py

Cache indépendant (Lot D1) pour les données avancées OKX reçues sur le canal 9102 :
- Open Interest (`OpenInterestUpdated`)
- Funding Rate (`FundingRateUpdated`)
- Liquidations récentes (`LiquidationOccurred`)

Complètement isolé de `CandleStore` et `PriceCache`.
"""

from __future__ import annotations

import math
import time
from collections import deque
from dataclasses import dataclass
from typing import Any


def _normalize_mt(market_type: Any) -> str:
    raw = market_type.value if hasattr(market_type, "value") else str(market_type)
    upper = raw.strip().upper()
    return "FUTURES" if upper == "SWAP" else upper


def _now_ms() -> int:
    return int(time.time() * 1000)


def _finite_float(val: Any) -> float | None:
    if val is None:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


@dataclass(slots=True, frozen=True)
class OpenInterestEntry:
    market_type: str
    symbol: str
    instrument_id: str
    oi_contracts: float
    oi_ccy: float
    oi_usd: float | None
    exchange_ts_ms: int
    received_ts_ms: int


@dataclass(slots=True, frozen=True)
class FundingRateEntry:
    market_type: str
    symbol: str
    instrument_id: str
    funding_rate: float
    next_funding_rate: float | None
    funding_time_ms: int
    next_funding_time_ms: int | None
    min_funding_rate: float | None
    max_funding_rate: float | None
    interest_rate: float | None
    method: str | None
    exchange_ts_ms: int
    received_ts_ms: int


@dataclass(slots=True, frozen=True)
class LiquidationEntry:
    market_type: str
    symbol: str
    instrument_id: str
    side: str
    pos_side: str | None
    bankruptcy_price: float
    size: float
    bankruptcy_loss: float | None
    exchange_ts_ms: int
    received_ts_ms: int


class AdvancedMarketCache:
    """Cache en lecture/écriture isolé pour Open Interest, Funding Rate et Liquidations."""

    def __init__(
        self,
        *,
        default_max_age_ms: int = 30_000,
        max_liquidations_per_symbol: int = 50,
    ) -> None:
        self._default_max_age_ms = max(1, int(default_max_age_ms))
        self._max_liqs = max(1, int(max_liquidations_per_symbol))
        self._open_interest: dict[tuple[str, str], OpenInterestEntry] = {}
        self._funding_rate: dict[tuple[str, str], FundingRateEntry] = {}
        self._liquidations: dict[tuple[str, str], deque[LiquidationEntry]] = {}

    def update_open_interest(
        self,
        payload: dict[str, Any],
        *,
        exchange_ts_ms: int | None = None,
        received_ts_ms: int | None = None,
    ) -> tuple[bool, OpenInterestEntry | None]:
        symbol = str(payload.get("symbol") or "").strip().upper()
        if not symbol:
            return False, None
        mt = _normalize_mt(payload.get("market_type") or "FUTURES")
        key = (mt, symbol)

        oi_contracts = _finite_float(payload.get("oi_contracts"))
        oi_ccy = _finite_float(payload.get("oi_ccy"))
        if oi_contracts is None or oi_ccy is None or oi_contracts < 0.0 or oi_ccy < 0.0:
            return False, self._open_interest.get(key)

        ex_ts = int(exchange_ts_ms or payload.get("exchange_ts_ms") or 0)
        if ex_ts <= 0:
            return False, self._open_interest.get(key)
        rx_ts = int(received_ts_ms or payload.get("received_ts_ms") or _now_ms())

        existing = self._open_interest.get(key)
        if existing is not None and ex_ts <= existing.exchange_ts_ms:
            return False, existing

        entry = OpenInterestEntry(
            market_type=mt,
            symbol=symbol,
            instrument_id=str(payload.get("instrument_id") or ""),
            oi_contracts=oi_contracts,
            oi_ccy=oi_ccy,
            oi_usd=_finite_float(payload.get("oi_usd")),
            exchange_ts_ms=ex_ts,
            received_ts_ms=rx_ts,
        )
        self._open_interest[key] = entry
        return True, entry

    def update_funding_rate(
        self,
        payload: dict[str, Any],
        *,
        exchange_ts_ms: int | None = None,
        received_ts_ms: int | None = None,
    ) -> tuple[bool, FundingRateEntry | None]:
        symbol = str(payload.get("symbol") or "").strip().upper()
        if not symbol:
            return False, None
        mt = _normalize_mt(payload.get("market_type") or "FUTURES")
        key = (mt, symbol)

        fr = _finite_float(payload.get("funding_rate"))
        if fr is None:
            return False, self._funding_rate.get(key)

        funding_time_ms = int(payload.get("funding_time_ms") or 0)
        ex_ts = int(exchange_ts_ms or payload.get("exchange_ts_ms") or funding_time_ms or 0)
        if ex_ts <= 0 or funding_time_ms <= 0:
            return False, self._funding_rate.get(key)
        rx_ts = int(received_ts_ms or payload.get("received_ts_ms") or _now_ms())

        existing = self._funding_rate.get(key)
        if existing is not None and ex_ts <= existing.exchange_ts_ms:
            return False, existing

        next_ft_raw = payload.get("next_funding_time_ms")
        next_ft = int(next_ft_raw) if next_ft_raw is not None else None

        entry = FundingRateEntry(
            market_type=mt,
            symbol=symbol,
            instrument_id=str(payload.get("instrument_id") or ""),
            funding_rate=fr,
            next_funding_rate=_finite_float(payload.get("next_funding_rate")),
            funding_time_ms=funding_time_ms,
            next_funding_time_ms=next_ft,
            min_funding_rate=_finite_float(payload.get("min_funding_rate")),
            max_funding_rate=_finite_float(payload.get("max_funding_rate")),
            interest_rate=_finite_float(payload.get("interest_rate")),
            method=str(payload["method"]) if payload.get("method") else None,
            exchange_ts_ms=ex_ts,
            received_ts_ms=rx_ts,
        )
        self._funding_rate[key] = entry
        return True, entry

    def add_liquidation(
        self,
        payload: dict[str, Any],
        *,
        exchange_ts_ms: int | None = None,
        received_ts_ms: int | None = None,
    ) -> tuple[bool, LiquidationEntry | None]:
        symbol = str(payload.get("symbol") or "").strip().upper()
        side = str(payload.get("side") or "").strip().lower()
        if not symbol or side not in ("buy", "sell"):
            return False, None
        mt = _normalize_mt(payload.get("market_type") or "FUTURES")
        key = (mt, symbol)

        bk_px = _finite_float(payload.get("bankruptcy_price"))
        size = _finite_float(payload.get("size"))
        if bk_px is None or size is None or bk_px <= 0.0 or size <= 0.0:
            return False, None

        ex_ts = int(exchange_ts_ms or payload.get("exchange_ts_ms") or 0)
        if ex_ts <= 0:
            return False, None
        rx_ts = int(received_ts_ms or payload.get("received_ts_ms") or _now_ms())

        entry = LiquidationEntry(
            market_type=mt,
            symbol=symbol,
            instrument_id=str(payload.get("instrument_id") or ""),
            side=side,
            pos_side=str(payload["pos_side"]) if payload.get("pos_side") else None,
            bankruptcy_price=bk_px,
            size=size,
            bankruptcy_loss=_finite_float(payload.get("bankruptcy_loss")),
            exchange_ts_ms=ex_ts,
            received_ts_ms=rx_ts,
        )
        bucket = self._liquidations.setdefault(key, deque(maxlen=self._max_liqs))
        bucket.append(entry)
        return True, entry

    # ==========================================================
    # Accesseurs en lecture seule & fraîcheur
    # ==========================================================

    def get_open_interest(
        self,
        symbol: str,
        market_type: Any = "FUTURES",
        *,
        max_age_ms: int | None = None,
        now_ms: int | None = None,
    ) -> OpenInterestEntry | None:
        entry = self._open_interest.get((_normalize_mt(market_type), symbol.strip().upper()))
        if entry is None:
            return None
        if max_age_ms is not None and not self.is_open_interest_fresh(
            symbol, market_type, max_age_ms=max_age_ms, now_ms=now_ms
        ):
            return None
        return entry

    def is_open_interest_fresh(
        self,
        symbol: str,
        market_type: Any = "FUTURES",
        *,
        max_age_ms: int | None = None,
        now_ms: int | None = None,
    ) -> bool:
        entry = self._open_interest.get((_normalize_mt(market_type), symbol.strip().upper()))
        if entry is None:
            return False
        limit_ms = self._default_max_age_ms if max_age_ms is None else max(1, int(max_age_ms))
        cur_ms = _now_ms() if now_ms is None else int(now_ms)
        return (cur_ms - entry.received_ts_ms) <= limit_ms

    def get_funding_rate(
        self,
        symbol: str,
        market_type: Any = "FUTURES",
        *,
        max_age_ms: int | None = None,
        now_ms: int | None = None,
    ) -> FundingRateEntry | None:
        entry = self._funding_rate.get((_normalize_mt(market_type), symbol.strip().upper()))
        if entry is None:
            return None
        if max_age_ms is not None and not self.is_funding_rate_fresh(
            symbol, market_type, max_age_ms=max_age_ms, now_ms=now_ms
        ):
            return None
        return entry

    def is_funding_rate_fresh(
        self,
        symbol: str,
        market_type: Any = "FUTURES",
        *,
        max_age_ms: int | None = None,
        now_ms: int | None = None,
    ) -> bool:
        entry = self._funding_rate.get((_normalize_mt(market_type), symbol.strip().upper()))
        if entry is None:
            return False
        limit_ms = self._default_max_age_ms if max_age_ms is None else max(1, int(max_age_ms))
        cur_ms = _now_ms() if now_ms is None else int(now_ms)
        return (cur_ms - entry.received_ts_ms) <= limit_ms

    def get_recent_liquidations(
        self,
        symbol: str,
        market_type: Any = "FUTURES",
    ) -> tuple[LiquidationEntry, ...]:
        bucket = self._liquidations.get((_normalize_mt(market_type), symbol.strip().upper()))
        return tuple(bucket) if bucket is not None else ()
