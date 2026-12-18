"""
core/models/timeframe_roles.py

Modèle déclaratif et fortement typé des rôles temporels (Timeframe Roles).
Remplace l'ancien modèle rigide dual-frame (HTF/LTF) par une allocation
sémantique et extensible des rôles (context, liquidity, structure, entry, etc.).

Contrats & Invariants :
1. Les timeframes sont normalisés (minuscules, sans espaces) et validés contre SUPPORTED_TIMEFRAMES.
2. Tout TimeframeRoleConfig est immuable (frozen dataclass + MappingProxyType).
3. Le trigger_role doit obligatoirement figurer parmi les rôles déclarés.
4. Le nombre de timeframes uniques découle dynamiquement de set(roles.values()).
5. Support de l'aliasing / timeframe collapsing (un même timeframe pour N rôles).
6. Fournit une méthode d'adaptation depuis l'ancien TimeframeProfile (from_legacy_profile).
"""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Final, Mapping, Sequence

# ==========================================================
# Timeframes Supportés et Durées en Minutes
# Source de vérité alignée sur Bybit V5 (market/websocket.py & market/futures_gateway.py)
# ==========================================================

TIMEFRAME_MINUTES: Final[dict[str, int]] = {
    "1m": 1,
    "3m": 3,
    "5m": 5,
    "15m": 15,
    "30m": 30,
    "1h": 60,
    "2h": 120,
    "4h": 240,
    "6h": 360,
    "12h": 720,
    "1d": 1440,
    "1w": 10080,
    "1m_month": 43200,
}

SUPPORTED_TIMEFRAMES: Final[tuple[str, ...]] = tuple(TIMEFRAME_MINUTES.keys())

# Hiérarchie standard de la stratégie SMC (tendance macro vers trigger micro)
STANDARD_SMC_ROLE_HIERARCHY: Final[tuple[str, ...]] = (
    "context",
    "liquidity",
    "structure",
    "entry",
)


def normalize_timeframe(tf: str) -> str:
    """
    Normalise la chaîne de caractères représentant un timeframe.
    Exemples : ' 1H ' -> '1h', '5M' -> '5m', '1D' -> '1d'.
    """
    if not isinstance(tf, str):
        raise TypeError(
            f"Le timeframe doit être de type str, reçu : {type(tf).__name__}"
        )
    val = tf.strip().lower()
    if val in ("1m_month", "month", "1mon", "m"):
        return "1m_month"
    return val


def validate_timeframe(tf: str) -> str:
    """
    Valide et normalise un timeframe contre la liste officielle supportée.

    Raises:
        TypeError: si tf n'est pas une chaîne.
        ValueError: si tf n'est pas dans SUPPORTED_TIMEFRAMES.
    """
    norm = normalize_timeframe(tf)
    if norm not in TIMEFRAME_MINUTES:
        raise ValueError(
            f"Timeframe '{tf}' non supporté. Valeurs supportées : {', '.join(SUPPORTED_TIMEFRAMES)}"
        )
    return norm


@dataclass(slots=True, frozen=True)
class TimeframeRoleConfig:
    """
    Configuration immuable des rôles temporels pour un slot.

    Attributs :
        roles : Mapping[rôle -> timeframe normalisé].
        trigger_role : Rôle dont la clôture déclenche l'évaluation (par défaut 'entry').
    """

    roles: Mapping[str, str]
    trigger_role: str = "entry"

    def __post_init__(self) -> None:
        if not self.roles:
            raise ValueError("TimeframeRoleConfig doit contenir au moins un rôle.")

        normalized_roles: dict[str, str] = {}
        for role, tf in self.roles.items():
            if not isinstance(role, str) or not role.strip():
                raise ValueError(f"Nom de rôle invalide : {role!r}")
            norm_role = role.strip().lower()
            norm_tf = validate_timeframe(tf)
            normalized_roles[norm_role] = norm_tf

        if not isinstance(self.trigger_role, str) or not self.trigger_role.strip():
            raise ValueError("Le trigger_role doit être une chaîne non vide.")

        norm_trigger = self.trigger_role.strip().lower()
        if norm_trigger not in normalized_roles:
            raise ValueError(
                f"trigger_role '{norm_trigger}' absent des rôles configurés : {list(normalized_roles.keys())}"
            )

        object.__setattr__(self, "roles", MappingProxyType(normalized_roles))
        object.__setattr__(self, "trigger_role", norm_trigger)

    def get_timeframe(self, role: str) -> str:
        """
        Retourne le timeframe normalisé associé à un rôle.

        Raises:
            KeyError: si le rôle n'est pas configuré.
        """
        norm_role = role.strip().lower()
        if norm_role not in self.roles:
            raise KeyError(
                f"Rôle '{role}' non configuré. Rôles disponibles : {list(self.roles.keys())}"
            )
        return self.roles[norm_role]

    def get(self, role: str, default: str | None = None) -> str | None:
        """Retourne le timeframe d'un rôle ou la valeur par défaut."""
        norm_role = role.strip().lower()
        return self.roles.get(norm_role, default)

    def has_role(self, role: str) -> bool:
        """Vérifie si un rôle est défini dans la configuration."""
        return role.strip().lower() in self.roles

    def __getitem__(self, role: str) -> str:
        return self.get_timeframe(role)

    def __contains__(self, role: str) -> bool:
        return self.has_role(role)

    @property
    def unique_timeframes(self) -> tuple[str, ...]:
        """
        Retourne l'ensemble dédupliqué des timeframes nécessaires,
        ordonnés du plus long au plus court.
        """
        unique_set = set(self.roles.values())
        return tuple(
            sorted(
                unique_set,
                key=lambda tf: TIMEFRAME_MINUTES.get(tf, 0),
                reverse=True,
            )
        )

    @property
    def trigger_timeframe(self) -> str:
        """Retourne le timeframe de déclenchement (trigger_role)."""
        return self.get_timeframe(self.trigger_role)

    def validate_temporal_order(
        self,
        hierarchy: Sequence[str] = STANDARD_SMC_ROLE_HIERARCHY,
    ) -> None:
        """
        Vérifie la cohérence temporelle pour les rôles présents dans la hiérarchie.
        Règle : duration(role_i) >= duration(role_{i+1}).

        Raises:
            ValueError: si un rôle supérieur est strictement plus rapide qu'un rôle inférieur.
        """
        present_roles = [r for r in hierarchy if r in self.roles]
        for i in range(len(present_roles) - 1):
            r1, r2 = present_roles[i], present_roles[i + 1]
            tf1, tf2 = self.roles[r1], self.roles[r2]
            m1, m2 = TIMEFRAME_MINUTES[tf1], TIMEFRAME_MINUTES[tf2]
            if m1 < m2:
                raise ValueError(
                    f"Incohérence temporelle : le rôle '{r1}' ({tf1}, {m1}m) "
                    f"est plus rapide que le rôle '{r2}' ({tf2}, {m2}m)."
                )

    @classmethod
    def from_legacy_profile(
        cls,
        profile: Any,
        trigger_role: str = "entry",
    ) -> TimeframeRoleConfig:
        """
        Construit un TimeframeRoleConfig équivalent à partir d'un ancien TimeframeProfile.
        Mappe :
        - context = htf
        - liquidity = ltf
        - structure = ltf
        - entry = ltf
        - trigger_role = trigger_role ('entry' par défaut)
        """
        htf = getattr(profile, "htf", None)
        ltf = getattr(profile, "ltf", None)
        if htf is None or ltf is None:
            raise TypeError(
                f"L'objet {profile} ne possède pas les attributs 'htf' et 'ltf'."
            )

        return cls(
            roles={
                "context": htf,
                "liquidity": ltf,
                "structure": ltf,
                "entry": ltf,
            },
            trigger_role=trigger_role,
        )
