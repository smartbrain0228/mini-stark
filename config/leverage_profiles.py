"""
config/leverage_profiles.py

Profils officiels de levier maximum.

Ce module est l'unique source de vérité concernant les limites de levier
autorisées pour chaque actif.

Le levier choisi représente toujours une LIMITE MAXIMALE.
La stratégie peut utiliser un levier inférieur, mais jamais supérieur.

Utilisé par :
- Telegram (menus)
- Leverage Manager
- Position Sizer

Exchange : Binance
"""

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class LeverageProfile:
    """
    Représente une limite maximale de levier.

    value :
        Levier maximum autorisé pour une position.

    La stratégie choisit ensuite le levier optimal
    sans jamais dépasser cette limite.
    """

    id: int
    value: int
    label: str
    custom: bool = False


LEVERAGE_PROFILES: Final[tuple[LeverageProfile, ...]] = (

    LeverageProfile(
        id=1,
        value=1,
        label="Max 1x",
    ),
    LeverageProfile(
        id=2,
        value=2,
        label="Max 2x",
    ),
    LeverageProfile(
        id=3,
        value=3,
        label="Max 3x",
    ),
    LeverageProfile(
        id=4,
        value=5,
        label="Max 5x",
    ),
    LeverageProfile(
        id=5,
        value=10,
        label="Max 10x",
    ),
    LeverageProfile(
        id=6,
        value=20,
        label="Max 20x",
    ),
    LeverageProfile(
        id=7,
        value=50,
        label="Max 50x",
    ),
    LeverageProfile(
        id=8,
        value=75,
        label="Max 75x",
    ),
    LeverageProfile(
        id=9,
        value=100,
        label="Max 100x",
    ),
    LeverageProfile(
        id=10,
        value=0,
        label="✏️ Personnalisé",
        custom=True,
    ),
)


PROFILE_MAP: Final[dict[int, LeverageProfile]] = {
    profile.id: profile for profile in LEVERAGE_PROFILES
}


def get_all_profiles() -> tuple[LeverageProfile, ...]:
    """Retourne tous les profils dans leur ordre officiel."""
    return LEVERAGE_PROFILES


def get_profile(profile_id: int) -> LeverageProfile:
    """
    Retourne un profil à partir de son identifiant.

    Raises:
        KeyError: si le profil n'existe pas.
    """
    return PROFILE_MAP[profile_id]