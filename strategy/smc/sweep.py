"""
strategy/smc/sweep.py
Shim de compatibilité vers le module mutualisé itc.
"""
from __future__ import annotations

from itc.models import SweepEvent
from itc.primitives.sweeps import find_sweep

__all__ = ["SweepEvent", "find_sweep"]