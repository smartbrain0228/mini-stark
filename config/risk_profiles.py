"""
config/risk_profiles.py

Profils officiels de risque maximum.

Ce module est l'unique source de vérité concernant les limites de risque
autorisées pour chaque actif.

Le risque choisi représente toujours une LIMITE MAXIMALE.
La stratégie peut utiliser une valeur inférieure, mais jamais supérieure.

Utilisé par :
- Telegram (menus)
- Risk Manager
- Position Sizer

Exchange : Binance
"""

from dataclasses import dataclass
from enum import Enum
from typing import Final


class RiskType(str, Enum):
    """Types de risque maximum disponibles."""

    FIXED = "fixed"
    PERCENTAGE = "percentage"


@dataclass(frozen=True, slots=True)
class RiskProfile:
    """
    Représente une limite maximale de risque.

    value :
        - FIXED       -> USDT maximum autorisé.
        - PERCENTAGE  -> Pourcentage maximum autorisé.

    La stratégie choisit ensuite la valeur optimale
    sans jamais dépasser cette limite.
    """

    id: int
    type: RiskType
    value: float
    label: str
    custom: bool = False


RISK_PROFILES: Final[tuple[RiskProfile, ...]] = (

    # ---------- Risque fixe maximum (USDT) ----------

    RiskProfile(
        id=1,
        type=RiskType.FIXED,
        value=1,
        label="Max 1 USDT",
    ),
    RiskProfile(
        id=2,
        type=RiskType.FIXED,
        value=5,
        label="Max 5 USDT",
    ),
    RiskProfile(
        id=3,
        type=RiskType.FIXED,
        value=10,
        label="Max 10 USDT",
    ),
    RiskProfile(
        id=4,
        type=RiskType.FIXED,
        value=25,
        label="Max 25 USDT",
    ),
    RiskProfile(
        id=5,
        type=RiskType.FIXED,
        value=50,
        label="Max 50 USDT",
    ),
    RiskProfile(
        id=6,
        type=RiskType.FIXED,
        value=100,
        label="Max 100 USDT",
    ),
    RiskProfile(
        id=7,
        type=RiskType.FIXED,
        value=250,
        label="Max 250 USDT",
    ),
    RiskProfile(
        id=8,
        type=RiskType.FIXED,
        value=500,
        label="Max 500 USDT",
    ),
    RiskProfile(
        id=9,
        type=RiskType.FIXED,
        value=0,
        label="✏️ Personnalisé",
        custom=True,
    ),

    # ---------- Risque maximum (%) ----------

    RiskProfile(
        id=10,
        type=RiskType.PERCENTAGE,
        value=0.25,
        label="Max 0.25 %",
    ),
    RiskProfile(
        id=11,
        type=RiskType.PERCENTAGE,
        value=0.50,
        label="Max 0.50 %",
    ),
    RiskProfile(
        id=12,
        type=RiskType.PERCENTAGE,
        value=1.00,
        label="Max 1.00 %",
    ),
    RiskProfile(
        id=13,
        type=RiskType.PERCENTAGE,
        value=2.00,
        label="Max 2.00 %",
    ),
    RiskProfile(
        id=14,
        type=RiskType.PERCENTAGE,
        value=3.00,
        label="Max 3.00 %",
    ),
    RiskProfile(
        id=15,
        type=RiskType.PERCENTAGE,
        value=5.00,
        label="Max 5.00 %",
    ),
    RiskProfile(
        id=16,
        type=RiskType.PERCENTAGE,
        value=0,
        label="✏️ Personnalisé",
        custom=True,
    ),
)


PROFILE_MAP: Final[dict[int, RiskProfile]] = {
    profile.id: profile for profile in RISK_PROFILES
}


def get_all_profiles() -> tuple[RiskProfile, ...]:
    """Retourne tous les profils dans leur ordre officiel."""
    return RISK_PROFILES


def get_profile(profile_id: int) -> RiskProfile:
    """
    Retourne un profil à partir de son identifiant.

    Raises:
        KeyError: si le profil n'existe pas.
    """
    return PROFILE_MAP[profile_id]


def get_fixed_profiles() -> tuple[RiskProfile, ...]:
    """Retourne uniquement les profils de risque fixe."""
    return tuple(
        profile
        for profile in RISK_PROFILES
        if profile.type == RiskType.FIXED
    )


def get_percentage_profiles() -> tuple[RiskProfile, ...]:
    """Retourne uniquement les profils de risque en pourcentage."""
    return tuple(
        profile
        for profile in RISK_PROFILES
        if profile.type == RiskType.PERCENTAGE
    )