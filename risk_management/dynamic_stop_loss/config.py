from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True, frozen=True)
class BreakEvenConfig:
    """
    Configuration du Break Even.

    Parameters
    ----------
    enabled
        Active ou désactive complètement le Break Even.

    trigger_rr
        Ratio Risk/Reward minimum avant d'activer
        le Break Even.

    fees_buffer
        Distance ajoutée (ou retirée pour un SHORT)
        afin de couvrir les frais d'entrée et de sortie.

    allow_only_once
        Empêche d'appliquer plusieurs fois le Break Even
        sur une même position.
    """

    enabled: bool = True

    trigger_rr: float = 1.0

    fees_buffer: float = 0.0

    allow_only_once: bool = True


@dataclass(slots=True, frozen=True)
class ProtectionConfig:
    """
    Configuration de la protection des profits.

    Cette configuration sera utilisée par
    protection.py après le Break Even.
    """

    enabled: bool = True

    minimum_rr: float = 2.0

    lock_percentage: float = 0.50


@dataclass(slots=True, frozen=True)
class DynamicStopLossConfig:
    """
    Configuration complète du Stop Loss dynamique.
    """

    break_even: BreakEvenConfig = BreakEvenConfig()

    protection: ProtectionConfig = ProtectionConfig()