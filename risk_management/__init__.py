"""
risk_management

Calculs auxiliaires de volatilité, ATR et Dynamic Take Profit.
"""

from .atr import calculate_atr
from .volatility import (
    calculate_volatility,
    volatility_multiplier,
)

__all__ = (
    "calculate_atr",
    "calculate_volatility",
    "volatility_multiplier",
)