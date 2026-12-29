"""
tests/test_dynamic_sizing.py

Tests unitaires isolés pour `risk_management/dynamic_sizing.py` (version finale) :
- 3 paramètres utilisateur : capital_initial (compte isolé), capital_max [1, max], leverage_max [x1, max].
- Relation exacte : notionnel == capital_engagé * levier_effectif.
- Inégalité exacte : margin_used + estimated_entry_fee <= available_balance.
- Respect de desired_capital (pas de sur-engagement forcé).
- Plus petit levier entier sûr, paliers MMR réels, sécurité liquidation BUY & SELL.
- Refus explicite sous 1 USDT ou lorsque la liquidation est trop proche du SL.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

# Contourne le cycle d'import préexistant (risk_management -> market -> core -> execution -> risk_management).
import market.candles  # noqa: F401

from risk_management.dynamic_sizing import (
    DEFAULT_PAPER_MMR_TIERS,
    MIN_CAPITAL_USDT,
    DynamicSizingRequest,
    compute_dynamic_sizing,
    estimate_isolated_liquidation_price,
)
from strategy.models import TradeSide


def test_exact_margin_notional_and_fee_inequalities() -> None:
    req = DynamicSizingRequest(
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        stop_loss=Decimal("95"),
        available_balance=Decimal("1000"),
        capital_max=Decimal("200"),
        max_risk_usdt=Decimal("20"),
        leverage_max=7,
    )
    res = compute_dynamic_sizing(req)
    assert res.accepted is True
    assert MIN_CAPITAL_USDT <= res.margin_used <= Decimal("200")
    assert 1 <= res.applied_leverage <= 7
    assert res.notional_value == res.margin_used * Decimal(res.applied_leverage)
    assert res.margin_used + res.estimated_entry_fee <= Decimal("1000")
    assert res.max_loss_with_fees <= Decimal("20.0000001")


def test_chooses_lowest_safe_leverage_not_max() -> None:
    req = DynamicSizingRequest(
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        stop_loss=Decimal("95"),
        available_balance=Decimal("1000"),
        capital_max=Decimal("500"),
        max_risk_usdt=Decimal("10"),
        leverage_max=7,
    )
    res = compute_dynamic_sizing(req)
    assert res.accepted is True
    assert res.applied_leverage == 1


def test_respects_desired_capital_lower_than_capital_max() -> None:
    req = DynamicSizingRequest(
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        stop_loss=Decimal("99"),
        available_balance=Decimal("1000"),
        capital_max=Decimal("200"),
        desired_capital=Decimal("50"),
        max_risk_usdt=Decimal("50"),
        leverage_max=1,
    )
    res = compute_dynamic_sizing(req)
    assert res.accepted is True
    assert res.margin_used <= Decimal("50")
    assert res.applied_leverage == 1


def test_sell_symmetry_and_liquidation_above_stop_loss() -> None:
    req = DynamicSizingRequest(
        side=TradeSide.SELL,
        entry_price=Decimal("100"),
        stop_loss=Decimal("105"),
        available_balance=Decimal("1000"),
        capital_max=Decimal("200"),
        max_risk_usdt=Decimal("15"),
        leverage_max=7,
    )
    res = compute_dynamic_sizing(req)
    assert res.accepted is True
    assert res.estimated_liquidation_price is not None
    assert res.estimated_liquidation_price > Decimal("105") * Decimal("1.005")
    assert res.notional_value == res.margin_used * Decimal(res.applied_leverage)


def test_mmr_tiers_increase_for_larger_notional() -> None:
    low_liq = estimate_isolated_liquidation_price(
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        leverage=10,
        mmr=DEFAULT_PAPER_MMR_TIERS[0].mmr,
    )
    high_liq = estimate_isolated_liquidation_price(
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        leverage=10,
        mmr=DEFAULT_PAPER_MMR_TIERS[-1].mmr,
    )
    assert high_liq > low_liq


def test_rejects_when_capital_engaged_below_1_usdt() -> None:
    req = DynamicSizingRequest(
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        stop_loss=Decimal("50"),
        available_balance=Decimal("1000"),
        capital_max=Decimal("200"),
        max_risk_usdt=Decimal("0.20"),
        leverage_max=7,
    )
    res = compute_dynamic_sizing(req)
    assert res.accepted is False
    assert res.rejection_reason is not None
    assert "minimum" in res.rejection_reason.lower()


def test_rejects_when_balance_cannot_cover_margin_plus_fees() -> None:
    req = DynamicSizingRequest(
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        stop_loss=Decimal("95"),
        available_balance=Decimal("0.50"),
        capital_max=Decimal("200"),
        max_risk_usdt=Decimal("10"),
        leverage_max=1,
    )
    res = compute_dynamic_sizing(req)
    assert res.accepted is False
    assert res.rejection_reason is not None


def test_rejects_invalid_request_parameters() -> None:
    with pytest.raises(ValueError, match="capital_max"):
        DynamicSizingRequest(
            side=TradeSide.BUY,
            entry_price=Decimal("100"),
            stop_loss=Decimal("95"),
            available_balance=Decimal("1000"),
            capital_max=Decimal("0.5"),
            max_risk_usdt=Decimal("10"),
            leverage_max=5,
        )

    with pytest.raises(ValueError, match="strictement supérieur"):
        DynamicSizingRequest(
            side=TradeSide.SELL,
            entry_price=Decimal("100"),
            stop_loss=Decimal("95"),
            available_balance=Decimal("1000"),
            capital_max=Decimal("200"),
            max_risk_usdt=Decimal("10"),
            leverage_max=5,
        )
