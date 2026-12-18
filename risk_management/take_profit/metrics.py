"""
take_profit/metrics.py

Structures de données utilisées par le moteur
de Take Profit Dynamique.

Aucune logique métier n'est implémentée ici.

Le moteur SMC fournit les événements (BOS, MSS, Sweep)
ainsi que la cible de prix.
Le moteur ATR fournit l'ATR.
Le moteur Volatility fournit la volatilité relative.
Le TimeframeProfile indique comment le TP dynamique
doit se comporter selon la stratégie ayant ouvert
la position.
"""

from __future__ import annotations

from dataclasses import dataclass

from config.timeframe_profiles import TimeframeProfile
from strategy.models import (
    Bias,
    BosEvent,
    MssEvent,
    SweepEvent,
)


@dataclass(slots=True, frozen=True)
class TakeProfitMetrics:
    """
    Données d'entrée du moteur de Take Profit Dynamique.

    Le TP dynamique ne calcule pas les événements SMC.
    Il consomme uniquement les résultats produits par
    les modules spécialisés.

    Le comportement dépend du TimeframeProfile utilisé
    par la stratégie ayant ouvert la position.
    """

    # ==========================================================
    # Position
    # ==========================================================

    side: Bias

    entry_price: float

    current_price: float

    current_take_profit: float

    # ==========================================================
    # Timeframes
    # ==========================================================

    timeframe_profile: TimeframeProfile

    # ==========================================================
    # Smart Money Concepts
    # ==========================================================

    bos: BosEvent | None

    mss: MssEvent | None

    liquidity: SweepEvent | None

    # Prix cible calculé par le moteur SMC.
    # Le TP dynamique utilise cette cible
    # sans connaître la logique qui l'a produite.
    target_price: float | None

    # ==========================================================
    # Indicateurs de volatilité
    # ==========================================================

    # Average True Range.
    atr: float

    # Volatilité relative du marché.
    volatility: float