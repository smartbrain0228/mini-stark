"""
risk_management/fees.py

Calcul des frais de trading.

Ce module fournit les calculs nécessaires au
Stop Loss Dynamique afin de protéger le capital.

Il ne décide jamais du déplacement du Stop Loss.
"""

from __future__ import annotations

from dataclasses import dataclass

from strategy.models import PositionSide


@dataclass(slots=True, frozen=True)
class FeeMetrics:
    """
    Données nécessaires au calcul des frais.
    """

    side: PositionSide

    # Prix moyen réel d'entrée
    entry_price: float

    # Quantité réellement exécutée
    quantity: float

    # Frais réels Binance (Live)
    # ou simulés (Démo)
    entry_fee: float

    # Taux estimé des frais de sortie.
    # Exemple : 0.001 = 0.1 %
    exit_fee_rate: float


@dataclass(slots=True, frozen=True)
class FeeResult:
    """
    Résultat des calculs.
    """

    entry_fee: float

    estimated_exit_fee: float

    total_fees: float

    # Buffer de prix nécessaire
    # pour couvrir tous les frais.
    fee_buffer: float


def calculate(metrics: FeeMetrics) -> FeeResult:
    """
    Calcule le coût total des frais ainsi que
    le buffer à appliquer au Break Even.
    """

    if metrics.quantity <= 0:
        raise ValueError("quantity must be greater than zero")

    if metrics.entry_price <= 0:
        raise ValueError("entry_price must be greater than zero")

    if metrics.entry_fee < 0:
        raise ValueError("entry_fee cannot be negative")

    if metrics.exit_fee_rate < 0:
        raise ValueError("exit_fee_rate cannot be negative")

    estimated_exit_fee = (
        metrics.entry_price
        * metrics.quantity
        * metrics.exit_fee_rate
    )

    total_fees = (
        metrics.entry_fee
        + estimated_exit_fee
    )

    fee_buffer = (
        total_fees
        / metrics.quantity
    )

    return FeeResult(
        entry_fee=metrics.entry_fee,
        estimated_exit_fee=estimated_exit_fee,
        total_fees=total_fees,
        fee_buffer=fee_buffer,
    )