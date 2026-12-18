"""
strategy/smc/pivots.py
Shim de compatibilité vers le module mutualisé itc.
"""
from __future__ import annotations

from itc.models import Pivot
from itc.primitives.pivots import find_pivots

__all__ = ["Pivot", "find_pivots"]