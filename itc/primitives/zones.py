from __future__ import annotations

from market.candles import Candle
from itc.models import Bias, PremiumDiscountResult, Zone


def _range(candles: list[Candle]) -> dict[str, float]:
    high = max(c.high for c in candles)
    low = min(c.low for c in candles)
    return {
        "high": high,
        "low": low,
        "midpoint": (high + low) / 2,
    }


def calculate_premium_discount(
    spot_htf: list[Candle],
    futures_htf: list[Candle],
    current_price: float,
    bias: Bias,
) -> PremiumDiscountResult:
    """
    Calcule les zones Premium / Discount et valide l'alignement Spot/Futures.
    """
    spot = _range(spot_htf)
    futures = _range(futures_htf)

    spot_zone = (
        Zone.DISCOUNT
        if current_price < spot["midpoint"]
        else Zone.PREMIUM
    )

    futures_zone = (
        Zone.DISCOUNT
        if current_price < futures["midpoint"]
        else Zone.PREMIUM
    )

    # ===========================
    # Achat
    # ===========================
    if bias == Bias.BULLISH or bias == "bullish":
        if (
            spot_zone == Zone.DISCOUNT
            and futures_zone == Zone.DISCOUNT
        ):
            return PremiumDiscountResult(
                spot_high=spot["high"],
                spot_low=spot["low"],
                spot_midpoint=spot["midpoint"],
                futures_high=futures["high"],
                futures_low=futures["low"],
                futures_midpoint=futures["midpoint"],
                spot_zone=spot_zone,
                futures_zone=futures_zone,
                is_discount=True,
                is_premium=False,
                is_valid=True,
                reason="Spot et Futures sont tous les deux en Discount.",
            )

        return PremiumDiscountResult(
            spot_high=spot["high"],
            spot_low=spot["low"],
            spot_midpoint=spot["midpoint"],
            futures_high=futures["high"],
            futures_low=futures["low"],
            futures_midpoint=futures["midpoint"],
            spot_zone=spot_zone,
            futures_zone=futures_zone,
            is_discount=False,
            is_premium=False,
            is_valid=False,
            reason="Attente d'un Discount confirmé sur Spot et Futures.",
        )

    # ===========================
    # Vente
    # ===========================
    if bias == Bias.BEARISH or bias == "bearish":
        if (
            spot_zone == Zone.PREMIUM
            and futures_zone == Zone.PREMIUM
        ):
            return PremiumDiscountResult(
                spot_high=spot["high"],
                spot_low=spot["low"],
                spot_midpoint=spot["midpoint"],
                futures_high=futures["high"],
                futures_low=futures["low"],
                futures_midpoint=futures["midpoint"],
                spot_zone=spot_zone,
                futures_zone=futures_zone,
                is_discount=False,
                is_premium=True,
                is_valid=True,
                reason="Spot et Futures sont tous les deux en Premium.",
            )

        return PremiumDiscountResult(
            spot_high=spot["high"],
            spot_low=spot["low"],
            spot_midpoint=spot["midpoint"],
            futures_high=futures["high"],
            futures_low=futures["low"],
            futures_midpoint=futures["midpoint"],
            spot_zone=spot_zone,
            futures_zone=futures_zone,
            is_discount=False,
            is_premium=False,
            is_valid=False,
            reason="Attente d'un Premium confirmé sur Spot et Futures.",
        )

    # ===========================
    # Bias neutre
    # ===========================
    return PremiumDiscountResult(
        spot_high=spot["high"],
        spot_low=spot["low"],
        spot_midpoint=spot["midpoint"],
        futures_high=futures["high"],
        futures_low=futures["low"],
        futures_midpoint=futures["midpoint"],
        spot_zone=spot_zone,
        futures_zone=futures_zone,
        is_discount=False,
        is_premium=False,
        is_valid=False,
        reason="Bias neutre.",
    )
