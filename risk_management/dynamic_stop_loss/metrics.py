from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True, frozen=True)
class PositionMetrics:
    """
    Métriques calculées d'une position ouverte.

    Cette classe est un simple conteneur de données.
    Elle ne contient aucune logique métier.
    """

    # Prix
    entry_price: float
    current_price: float
    current_stop_loss: float

    # Position
    quantity: float

    # Performance
    profit_usdt: float
    profit_percent: float

    # Mouvement du prix
    price_move: float

    # Gestion du risque
    initial_risk_per_unit: float
    current_reward_per_unit: float
    current_rr: float