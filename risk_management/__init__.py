"""
risk_management

Gestion centralisée du risque
du Trading Bot MVP.
"""

from .manager import RiskManager

from .fees import (
    FeeMetrics,
    FeeResult,
)

from .atr import calculate_atr

from .volatility import (
    calculate_volatility,
    volatility_multiplier,
)

__all__ = (
    "RiskManager",
    "calculate_atr",
    "FeeMetrics",
    "FeeResult",
    "calculate_volatility",
    "volatility_multiplier",
)