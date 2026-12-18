"""Calculs Decimal de frais propres au Paper Trading."""

from __future__ import annotations

from decimal import Decimal

from .models import decimal

PAPER_ENTRY_FEE_RATE = Decimal("0.001")
PAPER_EXIT_FEE_RATE = Decimal("0.001")


def fee(*, price: Decimal, quantity: Decimal, rate: Decimal) -> Decimal:
    return decimal(price) * decimal(quantity) * decimal(rate)
