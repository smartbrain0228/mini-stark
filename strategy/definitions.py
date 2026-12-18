"""
strategy/definitions.py

Contrat déclaratif des définitions de stratégies.
Définit les rôles requis, les rôles par défaut et le rôle déclencheur
de chaque stratégie, de manière complètement indépendante de la logique d'exécution.

Invariants :
- Une StrategyDefinition déclare ses rôles temporels requis (required_roles).
- default_roles doit couvrir l'intégralité des required_roles.
- trigger_role doit appartenir à required_roles.
- Aucune logique algorithmique (SMC / calculs) n'est présente ici.
"""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Mapping, Sequence

from core.models.timeframe_roles import TimeframeRoleConfig, validate_timeframe


@dataclass(slots=True, frozen=True)
class StrategyDefinition:
    """
    Définition contractuelle des caractéristiques d'une stratégie.

    Attributs :
        code : Identifiant unique de la stratégie (ex: 'strategy_1').
        name : Nom affiché (ex: 'Strategy_1').
        required_roles : Tuple des rôles temporels indispensables à la stratégie.
        default_roles : Dictionnaire des timeframes par défaut pour chaque rôle requis.
        trigger_role : Rôle de déclenchement de l'évaluation (par défaut 'entry').
        description : Brève description du modèle logique.
    """

    code: str
    name: str
    required_roles: tuple[str, ...]
    default_roles: Mapping[str, str]
    trigger_role: str = "entry"
    description: str = ""

    def __post_init__(self) -> None:
        if not self.code or not self.code.strip():
            raise ValueError("Le code de stratégie ne peut pas être vide.")
        if not self.name or not self.name.strip():
            raise ValueError("Le nom de stratégie ne peut pas être vide.")
        if not self.required_roles:
            raise ValueError("La stratégie doit déclarer au moins un rôle requis.")

        norm_required = tuple(r.strip().lower() for r in self.required_roles)
        norm_trigger = self.trigger_role.strip().lower()

        if norm_trigger not in norm_required:
            raise ValueError(
                f"trigger_role '{norm_trigger}' absent des required_roles : {norm_required}"
            )

        # Valider que tous les required_roles ont un default valide
        norm_defaults: dict[str, str] = {}
        for role, tf in self.default_roles.items():
            norm_role = role.strip().lower()
            norm_tf = validate_timeframe(tf)
            norm_defaults[norm_role] = norm_tf

        for req in norm_required:
            if req not in norm_defaults:
                raise ValueError(
                    f"Rôle requis '{req}' manquant dans default_roles pour '{self.code}'."
                )

        object.__setattr__(self, "required_roles", norm_required)
        object.__setattr__(self, "trigger_role", norm_trigger)
        object.__setattr__(self, "default_roles", MappingProxyType(norm_defaults))

    def create_default_config(self) -> TimeframeRoleConfig:
        """Génère la configuration TimeframeRoleConfig par défaut pour cette stratégie."""
        return TimeframeRoleConfig(
            roles=dict(self.default_roles),
            trigger_role=self.trigger_role,
        )


# ==========================================================
# Définition Officielle de Strategy 1
# ==========================================================

STRATEGY_1_DEFINITION: Final[StrategyDefinition] = StrategyDefinition(
    code="strategy_1",
    name="Strategy_1",
    required_roles=(
        "context",
        "liquidity",
        "structure",
        "entry",
    ),
    default_roles={
        "context": "1h",
        "liquidity": "5m",
        "structure": "5m",
        "entry": "5m",
    },
    trigger_role="entry",
    description="Liquidity Sweep + MSS + FVG",
)

STRATEGY_2_DEFINITION: Final[StrategyDefinition] = StrategyDefinition(
    code="strategy_2",
    name="Strategy_2",
    required_roles=(
        "context",
        "liquidity",
        "structure",
        "entry",
    ),
    default_roles={
        "context": "1h",
        "liquidity": "5m",
        "structure": "5m",
        "entry": "5m",
    },
    trigger_role="entry",
    description="Sweep + MSS + Breaker Block + FVG + Retest",
)


# ==========================================================
# Registre des Définitions de Stratégie
# ==========================================================

_DEFINITIONS: dict[str, StrategyDefinition] = {
    STRATEGY_1_DEFINITION.code: STRATEGY_1_DEFINITION,
    STRATEGY_2_DEFINITION.code: STRATEGY_2_DEFINITION,
}


def register_strategy_definition(definition: StrategyDefinition) -> None:
    """Enregistre ou met à jour une définition de stratégie."""
    _DEFINITIONS[definition.code] = definition


def get_strategy_definition(code: str) -> StrategyDefinition:
    """
    Récupère une définition de stratégie par son code.

    Raises:
        KeyError: si la stratégie n'est pas enregistrée.
    """
    code_norm = code.strip().lower()
    if code_norm not in _DEFINITIONS:
        raise KeyError(
            f"Définition introuvable pour la stratégie '{code}'. Disponibles : {list(_DEFINITIONS.keys())}"
        )
    return _DEFINITIONS[code_norm]


def get_all_strategy_definitions() -> tuple[StrategyDefinition, ...]:
    """Retourne toutes les définitions de stratégies enregistrées."""
    return tuple(_DEFINITIONS.values())
