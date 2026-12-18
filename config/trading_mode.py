"""
config/trading_mode.py

Modes d'environnement de trading.

Ce module est l'unique source de vérité concernant les environnements
de trading disponibles dans le bot.

Chaque actif possède deux environnements totalement indépendants :

- DEMO
- LIVE

Chaque environnement possède sa propre configuration :

- Stratégie
- Couple HTF/LTF
- Capital maximum
- Risque maximum
- Levier maximum
- Mode AUTO / MANUAL
- Positions
- Historique
- Statistiques
- PnL

Les deux environnements peuvent utiliser la même stratégie ou des
stratégies différentes, mais ils ne partagent jamais leur état.

Utilisé par :
- Telegram (menus)
- Demo Engine
- Live Engine
- Strategy Engine

Exchange : Binance
"""

from dataclasses import dataclass
from enum import Enum
from typing import Final


class TradingEnvironment(str, Enum):
    """Environnements de trading disponibles."""

    DEMO = "demo"
    LIVE = "live"
    PAPER = "paper"


@dataclass(frozen=True, slots=True)
class TradingModeProfile:
    """
    Représente un environnement de trading.
    """

    id: int
    environment: TradingEnvironment
    name: str
    description: str


TRADING_MODE_PROFILES: Final[tuple[TradingModeProfile, ...]] = (
    TradingModeProfile(
        id=1,
        environment=TradingEnvironment.DEMO,
        name="DEMO",
        description=(
            "Simulation complète avec les données temps réel de Binance. "
            "Aucun ordre réel n'est envoyé."
        ),
    ),
    TradingModeProfile(
        id=2,
        environment=TradingEnvironment.LIVE,
        name="LIVE",
        description=(
            "Trading réel avec les fonds disponibles sur le compte Binance."
        ),
    ),
    TradingModeProfile(
        id=3,
        environment=TradingEnvironment.PAPER,
        name="PAPER",
        description=(
            "Paper trading interne avec données publiques. "
            "Exécution virtuelle sans API privée."
        ),
    ),
)


PROFILE_MAP: Final[dict[TradingEnvironment, TradingModeProfile]] = {
    profile.environment: profile
    for profile in TRADING_MODE_PROFILES
}


def get_all_profiles() -> tuple[TradingModeProfile, ...]:
    """Retourne tous les environnements disponibles."""
    return TRADING_MODE_PROFILES


def get_profile(environment: TradingEnvironment) -> TradingModeProfile:
    """
    Retourne un environnement à partir de son identifiant.

    Raises:
        KeyError: si l'environnement n'existe pas.
    """
    return PROFILE_MAP[environment]


def resolve_trading_environment(value: str | None) -> TradingEnvironment:
    """
    Résout une chaîne (ex: 'PAPER', 'DEMO', 'LIVE') vers TradingEnvironment.
    Défaut si non spécifié : DEMO.
    """
    if not value or not value.strip():
        return TradingEnvironment.DEMO
    normalized = value.strip().lower()
    for env in TradingEnvironment:
        if env.value == normalized or env.name.lower() == normalized:
            return env
    raise ValueError(f"Environnement de trading non reconnu : '{value}'")