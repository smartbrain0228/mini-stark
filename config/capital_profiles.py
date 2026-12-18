"""
config/capital_profiles.py

Profils officiels de capital maximum.

Ce module est l'unique source de vérité concernant les limites de capital
autorisées pour chaque actif.

Le capital choisi représente toujours une LIMITE MAXIMALE.
La stratégie peut utiliser un montant inférieur, mais jamais supérieur.

Utilisé par :
- Telegram (menus)
- Position Sizer
- Risk Manager

Exchange : Binance
"""

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class CapitalProfile:
    """
    Représente une limite maximale de capital.

    value :
        Capital maximum (USDT) que la stratégie est autorisée
        à utiliser pour une position.

    La stratégie choisit ensuite le montant optimal
    sans jamais dépasser cette limite.
    """

    id: int
    value: float
    label: str
    custom: bool = False


CAPITAL_PROFILES: Final[tuple[CapitalProfile, ...]] = (

    CapitalProfile(
        id=1,
        value=10,
        label="Max 10 USDT",
    ),
    CapitalProfile(
        id=2,
        value=25,
        label="Max 25 USDT",
    ),
    CapitalProfile(
        id=3,
        value=50,
        label="Max 50 USDT",
    ),
    CapitalProfile(
        id=4,
        value=100,
        label="Max 100 USDT",
    ),
    CapitalProfile(
        id=5,
        value=250,
        label="Max 250 USDT",
    ),
    CapitalProfile(
        id=6,
        value=500,
        label="Max 500 USDT",
    ),
    CapitalProfile(
        id=7,
        value=1000,
        label="Max 1 000 USDT",
    ),
    CapitalProfile(
        id=8,
        value=2500,
        label="Max 2 500 USDT",
    ),
    CapitalProfile(
        id=9,
        value=5000,
        label="Max 5 000 USDT",
    ),
    CapitalProfile(
        id=10,
        value=0,
        label="✏️ Personnalisé",
        custom=True,
    ),
)


PROFILE_MAP: Final[dict[int, CapitalProfile]] = {
    profile.id: profile for profile in CAPITAL_PROFILES
}


def get_all_profiles() -> tuple[CapitalProfile, ...]:
    """Retourne tous les profils dans leur ordre officiel."""
    return CAPITAL_PROFILES


def get_profile(profile_id: int) -> CapitalProfile:
    """
    Retourne un profil à partir de son identifiant.

    Raises:
        KeyError: si le profil n'existe pas.
    """
    return PROFILE_MAP[profile_id]