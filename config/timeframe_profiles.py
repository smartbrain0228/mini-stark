"""
config/timeframe_profiles.py

Profils officiels HTF/LTF du bot.

Les profils sont utilisés par Telegram, le moteur de stratégie
et le moteur d'exécution.

Chaque actif choisit indépendamment l'un de ces profils.

Exchange : Binance
"""

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class TimeframeProfile:
    """Représente un couple HTF/LTF."""

    id: int
    name: str
    htf: str
    ltf: str


TIMEFRAME_PROFILES: Final[tuple[TimeframeProfile, ...]] = (
    TimeframeProfile(
        id=1,
        name="Swing",
        htf="1d",
        ltf="1h",
    ),
    TimeframeProfile(
        id=2,
        name="Intraday H4",
        htf="4h",
        ltf="15m",
    ),
    TimeframeProfile(
        id=3,
        name="Intraday H1",
        htf="1h",
        ltf="15m",
    ),
    TimeframeProfile(
        id=4,
        name="Scalping H1",
        htf="1h",
        ltf="5m",
    ),
    TimeframeProfile(
        id=5,
        name="Scalping M30",
        htf="30m",
        ltf="5m",
    ),
    TimeframeProfile(
        id=6,
        name="Ultra Scalping",
        htf="15m",
        ltf="1m",
    ),
)


PROFILE_MAP: Final[dict[int, TimeframeProfile]] = {
    profile.id: profile for profile in TIMEFRAME_PROFILES
}


def get_all_profiles() -> tuple[TimeframeProfile, ...]:
    """Retourne tous les profils dans leur ordre officiel."""
    return TIMEFRAME_PROFILES


def get_profile(profile_id: int) -> TimeframeProfile:
    """
    Retourne un profil à partir de son identifiant.

    Raises:
        KeyError: si le profil n'existe pas.
    """
    return PROFILE_MAP[profile_id]


# ==========================================================
# Timeframes Unitaires pour Dynamic SL / TP Monitors
# ==========================================================

MONITOR_TIMEFRAMES: Final[tuple[str, ...]] = (
    "1m",
    "3m",
    "5m",
    "15m",
    "30m",
    "1h",
)

MONITOR_TIMEFRAME_TO_ID: Final[dict[str, int]] = {
    "1m": 1,
    "3m": 2,
    "5m": 3,
    "15m": 4,
    "30m": 5,
    "1h": 6,
}

ID_TO_MONITOR_TIMEFRAME: Final[dict[int, str]] = {
    1: "1m",
    2: "3m",
    3: "5m",
    4: "15m",
    5: "30m",
    6: "1h",
}


def get_all_monitor_timeframes() -> tuple[str, ...]:
    """Retourne tous les timeframes unitaires de monitoring supportés."""
    return MONITOR_TIMEFRAMES


def get_monitor_timeframe_id(timeframe: str) -> int:
    """
    Retourne l'identifiant entier associé à un timeframe unitaire de monitoring.

    Raises:
        KeyError: si le timeframe n'est pas supporté.
    """
    return MONITOR_TIMEFRAME_TO_ID[timeframe.lower()]


def get_monitor_timeframe_by_id(timeframe_id: int) -> str:
    """
    Retourne le timeframe unitaire de monitoring à partir de son identifiant entier.

    Raises:
        KeyError: si l'identifiant est inconnu.
    """
    return ID_TO_MONITOR_TIMEFRAME[timeframe_id]