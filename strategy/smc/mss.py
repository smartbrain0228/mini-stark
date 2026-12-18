"""
strategy/smc/mss.py
Shim de compatibilité vers le module mutualisé itc.
"""
from __future__ import annotations

from itc.models import MssEvent
from itc.primitives.mss import find_mss

__all__ = ["MssEvent", "find_mss"]