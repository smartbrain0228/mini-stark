from __future__ import annotations

import bisect
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from core.models.slot_config import SlotConfig


@dataclass(slots=True, frozen=True)
class Candle:
    """
    Représente une bougie OHLCV.
    """

    time: int

    open: float
    high: float
    low: float
    close: float

    volume: float


def _insert_or_replace_candle(candle_list: list[Candle], candle: Candle) -> None:
    """
    Insère une bougie de manière strictement ordonnée et sans doublon temporel.
    - Si la bougie est plus récente que la dernière : append
    - Si la bougie a le même timestamp qu'une bougie existante : remplace (déduplication)
    - Si la bougie est ancienne / intermédiaire : insère à sa position chronologique exacte
    """
    if not candle_list:
        candle_list.append(candle)
        return

    # Cas nominal le plus fréquent : bougie suivante dans le temps
    if candle.time > candle_list[-1].time:
        candle_list.append(candle)
        return

    # Cas de déduplication immédiate : même timestamp que la dernière bougie
    if candle.time == candle_list[-1].time:
        candle_list[-1] = candle
        return

    # Cas d'insertion triée pour bougie passée ou reçue hors séquence
    times = [c.time for c in candle_list]
    idx = bisect.bisect_left(times, candle.time)
    if idx < len(candle_list) and candle_list[idx].time == candle.time:
        candle_list[idx] = candle
    else:
        candle_list.insert(idx, candle)


def _clean_and_sort_candles(candles: list[Candle]) -> list[Candle]:
    """
    Déduplique et ordonne chronologiquement une série de bougies.
    """
    if not candles:
        return []
    seen: dict[int, Candle] = {}
    for c in candles:
        seen[c.time] = c
    return [seen[t] for t in sorted(seen.keys())]


def _canonical_key(
    market_type: Any,
    symbol: str,
    timeframe: str,
) -> tuple[str, str, str]:
    """Normalise la clé de stockage (market_type, symbol, timeframe)."""
    mt_str = market_type.value if hasattr(market_type, "value") else str(market_type)
    return (mt_str.upper(), symbol.upper(), timeframe.lower())


class CandleStore:
    """
    Stocke les bougies de marché de manière défensive, ordonnée, dédupliquée
    et strictement isolée par clé canonique (market_type, symbol, timeframe).

    Structure :
    {
        ("FUTURES", "BTCUSDT", "1h"): [...],
        ("FUTURES", "BTCUSDT", "4h"): [...],
        ("FUTURES", "BTCUSDT", "5m"): [...],
        ("FUTURES", "BTCUSDT", "15m"): [...],
        ("SPOT", "BTCUSDT", "1h"): [...],
        ("SPOT", "BTCUSDT", "4h"): [...],
    }
    """

    def __init__(self) -> None:
        self._store: dict[tuple[str, str, str], list[Candle]] = {}

    def _ensure_series(self, key: tuple[str, str, str]) -> list[Candle]:
        if key not in self._store:
            self._store[key] = []
        return self._store[key]

    # ==========================
    # API Canonique Multi-Timeframe
    # ==========================

    def add_candle(
        self,
        symbol: str,
        timeframe: str,
        candle: Candle,
        market_type: Any = "FUTURES",
        **kwargs: Any,
    ) -> None:
        """
        Ajoute ou met à jour une bougie pour un flux (market_type, symbol, timeframe)
        avec déduplication temporelle stricte et ordre chronologique garanti.
        """
        # Support kwargs pour category historique
        if "category" in kwargs and market_type == "FUTURES":
            cat = kwargs["category"]
            if "spot" in cat.lower():
                market_type = "SPOT"
        key = _canonical_key(market_type, symbol, timeframe)
        series = self._ensure_series(key)
        _insert_or_replace_candle(series, candle)

    def get_candles(
        self,
        symbol: str,
        timeframe: str,
        market_type: Any = "FUTURES",
    ) -> list[Candle]:
        """
        Retourne la série temporelle ordonnée pour (market_type, symbol, timeframe).
        """
        key = _canonical_key(market_type, symbol, timeframe)
        return self._store.get(key, [])

    def set_candles(
        self,
        symbol: str,
        timeframe: str,
        market_type: Any,
        candles: list[Candle],
    ) -> None:
        """
        Définit et assainit en masse une série de bougies (REST history).
        """
        key = _canonical_key(market_type, symbol, timeframe)
        self._store[key] = _clean_and_sort_candles(candles)

    def get_candles_for_slot(
        self,
        config: SlotConfig,
    ) -> tuple[list[Candle], list[Candle], list[Candle]]:
        """
        Retourne le triplet (spot_htf, futures_htf, futures_ltf)
        spécifiquement adapté au SlotConfig d'un slot donné.
        """
        symbol = config.asset_symbol
        htf = config.strategy_timeframe_profile.htf
        ltf = config.strategy_timeframe_profile.ltf

        spot_htf = self.get_candles(symbol, htf, "SPOT")
        futures_htf = self.get_candles(symbol, htf, "FUTURES")
        futures_ltf = self.get_candles(symbol, ltf, "FUTURES")
        return spot_htf, futures_htf, futures_ltf

    # ==========================
    # Méthodes de compatibilité Spot
    # ==========================

    def set_spot_htf(
        self,
        *,
        symbol: str,
        candles: list[Candle],
        timeframe: str = "1h",
    ) -> None:
        self.set_candles(symbol, timeframe, "SPOT", candles)

    def get_spot_htf(
        self,
        symbol: str,
        timeframe: str = "1h",
    ) -> list[Candle]:
        return self.get_candles(symbol, timeframe, "SPOT")

    def add_spot_htf(
        self,
        symbol: str,
        candle: Candle,
        timeframe: str = "1h",
    ) -> None:
        self.add_candle(symbol, timeframe, candle, "SPOT")

    # ==========================
    # Méthodes de compatibilité Futures HTF
    # ==========================

    def set_futures_htf(
        self,
        *,
        symbol: str,
        candles: list[Candle],
        timeframe: str = "1h",
    ) -> None:
        self.set_candles(symbol, timeframe, "FUTURES", candles)

    def get_futures_htf(
        self,
        symbol: str,
        timeframe: str = "1h",
    ) -> list[Candle]:
        return self.get_candles(symbol, timeframe, "FUTURES")

    def add_futures_htf(
        self,
        symbol: str,
        candle: Candle,
        timeframe: str = "1h",
    ) -> None:
        self.add_candle(symbol, timeframe, candle, "FUTURES")

    # ==========================
    # Méthodes de compatibilité Futures LTF
    # ==========================

    def set_futures_ltf(
        self,
        *,
        symbol: str,
        candles: list[Candle],
        timeframe: str = "5m",
    ) -> None:
        self.set_candles(symbol, timeframe, "FUTURES", candles)

    def get_futures_ltf(
        self,
        symbol: str,
        timeframe: str = "5m",
    ) -> list[Candle]:
        return self.get_candles(symbol, timeframe, "FUTURES")

    def add_futures_ltf(
        self,
        symbol: str,
        candle: Candle,
        timeframe: str = "5m",
    ) -> None:
        self.add_candle(symbol, timeframe, candle, "FUTURES")

    # ==========================
    # Utilitaires globaux
    # ==========================

    def get_market_data(
        self,
        symbol: str,
        spot_htf: str = "1h",
        futures_htf: str = "1h",
        futures_ltf: str = "5m",
    ) -> tuple[list[Candle], list[Candle], list[Candle]]:
        """
        Retourne le triplet de bougies pour les timeframes demandés.
        """
        return (
            self.get_candles(symbol, spot_htf, "SPOT"),
            self.get_candles(symbol, futures_htf, "FUTURES"),
            self.get_candles(symbol, futures_ltf, "FUTURES"),
        )

    def clear_symbol(
        self,
        symbol: str,
    ) -> None:
        """Supprime toutes les séries (Spot et Futures, tous timeframes) pour un symbole donné."""
        sym_up = symbol.upper()
        keys_to_del = [k for k in self._store if k[1] == sym_up]
        for k in keys_to_del:
            del self._store[k]

    def clear(self) -> None:
        """Supprime toutes les séries du store."""
        self._store.clear()

    def symbols(self) -> list[str]:
        """Retourne la liste dédupliquée des symboles suivis."""
        return sorted(list({k[1] for k in self._store}))