"""
strategy/smc/fvg.py
Shim de compatibilité vers le module mutualisé itc.
"""
from __future__ import annotations

from itc.models import FvgEvent
from itc.primitives.fvg import find_fvg

__all__ = ["FvgEvent", "find_fvg"]