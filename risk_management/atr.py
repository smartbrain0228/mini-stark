from __future__ import annotations

from market.candles import Candle


DEFAULT_ATR_PERIOD = 14


def calculate_atr(
    candles: list[Candle],
    period: int = DEFAULT_ATR_PERIOD,
) -> float:
    """
    Calcule l'Average True Range (ATR).

    L'ATR mesure la volatilité réelle du marché
    à partir du True Range.

    Paramètres
    ----------
    candles:
        Liste des bougies.

    period:
        Nombre de bougies utilisées pour le calcul.

    Retour
    ------
    float
        Valeur de l'ATR.

    Si le nombre de bougies est insuffisant,
    retourne 0.0.
    """

    if len(candles) < period + 1:
        return 0.0

    true_ranges: list[float] = []

    for index in range(-period, 0):
        current = candles[index]
        previous = candles[index - 1]

        true_range = max(
            current.high - current.low,
            abs(current.high - previous.close),
            abs(current.low - previous.close),
        )

        true_ranges.append(true_range)

    return sum(true_ranges) / period


__all__ = (
    "DEFAULT_ATR_PERIOD",
    "calculate_atr",
)