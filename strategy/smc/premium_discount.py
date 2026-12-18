"""
strategy/smc/premium_discount.py
Shim de compatibilité vers le module mutualisé itc.
"""
from __future__ import annotations

from itc.models import PremiumDiscountResult
from itc.primitives.zones import calculate_premium_discount

__all__ = ["PremiumDiscountResult", "calculate_premium_discount"]