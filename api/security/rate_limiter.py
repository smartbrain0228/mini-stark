"""
api/security/rate_limiter.py

Limiteur de débit en mémoire par fenêtre glissante (SlidingWindowRateLimiter) — Lot E6.1.
- Thread-safe et borné en mémoire (nettoyage automatique des clés expirées).
- Supporte une horloge injectable pour des tests déterministes sans `sleep()`.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
import math
import threading
import time
from typing import Callable

from .auth import SecurityError


class RateLimitExceededError(SecurityError):
    """Raised when a client exceeds the allowed request rate within the sliding window."""

    def __init__(
        self,
        *,
        retry_after_sec: int,
        limit: int,
        window_sec: float,
        message: str = "Trop de requêtes. Veuillez réessayer ultérieurement.",
    ) -> None:
        super().__init__(code="RATE_LIMIT_EXCEEDED", message=message, status_code=429)
        self.retry_after_sec = max(1, int(retry_after_sec))
        self.limit = int(limit)
        self.window_sec = float(window_sec)


@dataclass(frozen=True)
class RateLimitCheckResult:
    allowed: bool
    limit: int
    remaining: int
    retry_after_sec: int


class SlidingWindowRateLimiter:
    """
    Limiteur de débit par fenêtre glissante en mémoire.
    """

    def __init__(
        self,
        *,
        max_requests: int,
        window_sec: float,
        max_tracked_keys: int = 2048,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_requests < 1:
            raise ValueError("max_requests doit être >= 1.")
        if window_sec <= 0:
            raise ValueError("window_sec doit être > 0.")
        self._max_requests = int(max_requests)
        self._window_sec = float(window_sec)
        self._max_tracked_keys = max(16, int(max_tracked_keys))
        self._clock = clock
        self._buckets: dict[str, deque[float]] = {}
        self._lock = threading.Lock()

    @property
    def max_requests(self) -> int:
        return self._max_requests

    @property
    def window_sec(self) -> float:
        return self._window_sec

    def _prune_bucket(self, bucket: deque[float], cutoff: float) -> None:
        while bucket and bucket[0] <= cutoff:
            bucket.popleft()

    def _evict_expired_keys(self, cutoff: float) -> None:
        empty_keys = []
        for k, b in self._buckets.items():
            self._prune_bucket(b, cutoff)
            if not b:
                empty_keys.append(k)
        for k in empty_keys:
            self._buckets.pop(k, None)

        if len(self._buckets) >= self._max_tracked_keys:
            # Remove the oldest active key to keep memory strictly bounded
            oldest_key = min(
                self._buckets.keys(),
                key=lambda k: self._buckets[k][-1] if self._buckets[k] else 0.0,
            )
            self._buckets.pop(oldest_key, None)

    def check(self, key: str) -> RateLimitCheckResult:
        """
        Vérifie et enregistre une tentative pour `key`.
        Retourne `RateLimitCheckResult(allowed=...)`.
        """
        norm_key = str(key or "anonymous").strip() or "anonymous"
        now = float(self._clock())
        cutoff = now - self._window_sec

        with self._lock:
            if norm_key not in self._buckets and len(self._buckets) >= self._max_tracked_keys:
                self._evict_expired_keys(cutoff)

            bucket = self._buckets.get(norm_key)
            if bucket is None:
                bucket = deque()
                self._buckets[norm_key] = bucket
            else:
                self._prune_bucket(bucket, cutoff)

            if len(bucket) >= self._max_requests:
                oldest_in_window = bucket[0]
                retry_after = max(1, int(math.ceil((oldest_in_window + self._window_sec) - now)))
                return RateLimitCheckResult(
                    allowed=False,
                    limit=self._max_requests,
                    remaining=0,
                    retry_after_sec=retry_after,
                )

            bucket.append(now)
            remaining = max(0, self._max_requests - len(bucket))
            return RateLimitCheckResult(
                allowed=True,
                limit=self._max_requests,
                remaining=remaining,
                retry_after_sec=0,
            )

    def enforce(self, key: str) -> RateLimitCheckResult:
        """
        Vérifie le quota pour `key` et lève `RateLimitExceededError` (HTTP 429) en cas de dépassement.
        """
        result = self.check(key)
        if not result.allowed:
            raise RateLimitExceededError(
                retry_after_sec=result.retry_after_sec,
                limit=self._max_requests,
                window_sec=self._window_sec,
            )
        return result

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()
