from __future__ import annotations

from datetime import UTC, datetime


def utc_now() -> datetime:
    """
    Retourne la date et l'heure UTC.
    """

    return datetime.now(UTC)


def utc_timestamp() -> int:
    """
    Retourne le timestamp UTC actuel.
    """

    return int(utc_now().timestamp())


def round_price(
    price: float,
    precision: int = 8,
) -> float:
    """
    Arrondit un prix.
    """

    return round(price, precision)


def round_quantity(
    quantity: float,
    precision: int = 8,
) -> float:
    """
    Arrondit une quantité.
    """

    return round(quantity, precision)


def percentage(
    value: float,
    percent: float,
) -> float:
    """
    Calcule un pourcentage.
    """

    return value * (percent / 100)


def clamp(
    value: float,
    minimum: float,
    maximum: float,
) -> float:
    """
    Force une valeur entre un minimum et un maximum.
    """

    return max(
        minimum,
        min(value, maximum),
    )