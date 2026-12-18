"""
config/mode.py

Modes d'exécution de la stratégie.

Ce module est l'unique source de vérité concernant les modes
de fonctionnement disponibles pour chaque actif.

Chaque actif choisit indépendamment son mode.

Utilisé par :
- Telegram (menus)
- Strategy Engine
- Execution Engine

Exchange : Binance
"""

from dataclasses import dataclass
from enum import Enum
from typing import Final


class TradingMode(str, Enum):
    """Modes de fonctionnement disponibles."""

    AUTO = "auto"
    MANUAL = "manual"


@dataclass(frozen=True, slots=True)
class ModeProfile:
    """
    Représente un mode de fonctionnement.

    AUTO
        La stratégie analyse, décide et exécute automatiquement.
        Telegram informe simplement des décisions prises.

    MANUAL
        La stratégie analyse le marché et envoie un signal.
        L'utilisateur décide d'exécuter ou non la position.
        Si les conditions disparaissent avant la confirmation,
        le signal expire automatiquement.
    """

    id: int
    mode: TradingMode
    name: str
    description: str


MODE_PROFILES: Final[tuple[ModeProfile, ...]] = (
    ModeProfile(
        id=1,
        mode=TradingMode.AUTO,
        name="AUTO",
        description=(
            "Analyse, décision et exécution entièrement automatiques."
        ),
    ),
    ModeProfile(
        id=2,
        mode=TradingMode.MANUAL,
        name="MANUAL",
        description=(
            "Analyse automatique, validation manuelle par Telegram."
        ),
    ),
)


PROFILE_MAP: Final[dict[TradingMode, ModeProfile]] = {
    profile.mode: profile for profile in MODE_PROFILES
}


def get_all_profiles() -> tuple[ModeProfile, ...]:
    """Retourne tous les modes disponibles."""
    return MODE_PROFILES


def get_profile(mode: TradingMode) -> ModeProfile:
    """
    Retourne un mode à partir de son identifiant.

    Raises:
        KeyError: si le mode n'existe pas.
    """
    return PROFILE_MAP[mode]