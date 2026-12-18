"""
strategy/smc/bos.py
Shim de compatibilité vers le module mutualisé itc.
"""
from __future__ import annotations

from itc.models import BosEvent
from itc.primitives.bos import find_bos

__all__ = ["BosEvent", "find_bos"]