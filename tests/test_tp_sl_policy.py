"""
tests/test_tp_sl_policy.py

Tests unitaires isolés pour `risk_management/tp_sl_policy.py` (Étape 1).
Aucune dépendance réseau, SQLite, OKX ou Telegram.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import pytest

# Contourne le cycle d'import préexistant (risk_management -> market -> core -> execution -> risk_management)
# sans modifier les fichiers existants en Étape 1.
import market.candles  # noqa: F401

from risk_management.tp_sl_policy import (
    TpSlExitReason,
    TpSlMode,
    TpSlPolicyEvaluator,
    TpSlPolicySnapshot,
)
from strategy.models import TradeSide


@dataclass(frozen=True)
class FakeCandle:
    open: float
    high: float
    low: float
    close: float
    volume: float = 100.0
    time: int = 0


def _flat_candles(price: float, count: int = 8) -> list[FakeCandle]:
    return [FakeCandle(open=price, high=price + 0.5, low=price - 0.5, close=price) for _ in range(count)]


def _buy_trailing_candles() -> list[FakeCandle]:
    """
    Série produisant des pivots bas strictement au-dessus de l'entrée (100.0)
    et une volatilité suffisante pour déclencher le trailing BUY.
    """
    return [
        FakeCandle(100.0, 102.0, 99.0, 101.0),
        FakeCandle(101.0, 104.0, 100.5, 103.5),
        FakeCandle(103.5, 106.0, 102.0, 105.0),
        FakeCandle(105.0, 105.5, 103.0, 104.0),
        FakeCandle(104.0, 104.5, 101.5, 102.5),  # pivot low = 101.5 (> 100.0)
        FakeCandle(102.5, 106.5, 102.0, 106.0),
        FakeCandle(106.0, 109.0, 105.0, 108.0),
        FakeCandle(108.0, 110.0, 106.5, 109.0),
    ]


def _sell_trailing_candles() -> list[FakeCandle]:
    """
    Série produisant des pivots hauts strictement sous l'entrée (100.0)
    et une volatilité suffisante pour déclencher le trailing SELL.
    """
    return [
        FakeCandle(100.0, 101.0, 98.0, 99.0),
        FakeCandle(99.0, 99.5, 96.0, 96.5),
        FakeCandle(96.5, 98.0, 94.0, 95.0),
        FakeCandle(95.0, 97.0, 94.5, 96.0),
        FakeCandle(96.0, 98.5, 95.5, 97.5),  # pivot high = 98.5 (< 100.0)
        FakeCandle(97.5, 98.0, 93.5, 94.0),
        FakeCandle(94.0, 95.0, 91.0, 92.0),
        FakeCandle(92.0, 93.5, 90.0, 91.0),
    ]


def _buy_dynamic_tp_candles() -> list[FakeCandle]:
    """Série haussière avec un pivot haut (118.0) au-dessus du TP initial (110.0)."""
    return [
        FakeCandle(100.0, 105.0, 99.0, 104.0),
        FakeCandle(104.0, 110.0, 103.0, 109.0),
        FakeCandle(109.0, 118.0, 108.0, 115.0),  # pivot high = 118.0 (> 110.0)
        FakeCandle(115.0, 116.0, 105.0, 107.0),
        FakeCandle(107.0, 109.0, 104.0, 106.0),
        FakeCandle(106.0, 109.5, 105.0, 108.0),
    ]


def _sell_dynamic_tp_candles() -> list[FakeCandle]:
    """Série baissière avec un pivot bas (82.0) sous le TP initial (90.0)."""
    return [
        FakeCandle(100.0, 101.0, 95.0, 96.0),
        FakeCandle(96.0, 97.0, 90.0, 91.0),
        FakeCandle(91.0, 92.0, 82.0, 85.0),  # pivot low = 82.0 (< 90.0)
        FakeCandle(85.0, 95.0, 84.0, 93.0),
        FakeCandle(93.0, 96.0, 91.0, 94.0),
        FakeCandle(94.0, 95.0, 90.5, 92.0),
    ]


# 1. FIXED BUY : SL et TP inchangés
def test_fixed_buy_keeps_sl_and_tp_unchanged() -> None:
    policy = TpSlPolicySnapshot.fixed()
    candles = _buy_dynamic_tp_candles()
    decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("120"),
        candles=candles,
    )
    assert decision.action == "HOLD"
    assert not decision.should_close
    assert decision.new_stop_loss is None
    assert decision.new_take_profit is None
    assert decision.is_be_reached is False
    assert not decision.break_even_triggered
    assert not decision.trailing_triggered
    assert not decision.dynamic_tp_triggered


# 2. FIXED SELL : SL et TP inchangés
def test_fixed_sell_keeps_sl_and_tp_unchanged() -> None:
    policy = TpSlPolicySnapshot.fixed()
    candles = _sell_dynamic_tp_candles()
    decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.SELL,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("105"),
        current_take_profit=Decimal("80"),
        candles=candles,
    )
    assert decision.action == "HOLD"
    assert not decision.should_close
    assert decision.new_stop_loss is None
    assert decision.new_take_profit is None
    assert decision.is_be_reached is False


# 3. FIXED à +1R : aucun Break-Even
def test_fixed_at_plus_1r_does_not_trigger_break_even() -> None:
    policy = TpSlPolicySnapshot.fixed()
    candles = [FakeCandle(100.0, 106.0, 100.0, 105.0)]  # +1R atteint (entry=100, sl=95, R=5)
    decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("115"),
        candles=candles,
    )
    assert decision.action == "HOLD"
    assert decision.new_stop_loss is None
    assert decision.is_be_reached is False
    assert not decision.break_even_triggered


# 4. DYNAMIC BUY : Break-Even à +1R
def test_dynamic_buy_break_even_at_plus_1r() -> None:
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=False,
        enable_dynamic_tp=False,
    )
    candles = [FakeCandle(100.0, 106.0, 100.0, 105.0)]  # close=105 == entry(100) + R(5)
    decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("115"),
        candles=candles,
    )
    assert decision.action == "HOLD"
    assert decision.new_stop_loss == Decimal("100")
    assert decision.is_be_reached is True
    assert decision.break_even_triggered is True
    assert decision.new_take_profit is None


# 5. DYNAMIC SELL : Break-Even à +1R
def test_dynamic_sell_break_even_at_plus_1r() -> None:
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=False,
        enable_dynamic_tp=False,
    )
    candles = [FakeCandle(100.0, 100.0, 94.0, 95.0)]  # close=95 == entry(100) - R(5)
    decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.SELL,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("105"),
        current_take_profit=Decimal("85"),
        candles=candles,
    )
    assert decision.action == "HOLD"
    assert decision.new_stop_loss == Decimal("100")
    assert decision.is_be_reached is True
    assert decision.break_even_triggered is True
    assert decision.new_take_profit is None


# 6. Trailing Stop après Break-Even (BUY et SELL)
def test_trailing_stop_after_break_even_buy_and_sell() -> None:
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=True,
        enable_dynamic_tp=False,
        low_volatility_threshold=Decimal("0"),
    )

    buy_decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("100"),
        current_take_profit=Decimal("120"),
        candles=_buy_trailing_candles(),
        initial_stop_loss=Decimal("95"),
        is_be_reached=True,
    )
    assert buy_decision.action == "HOLD"
    assert buy_decision.trailing_triggered is True
    assert buy_decision.new_stop_loss == Decimal("101.5")
    assert buy_decision.last_swing_sl == Decimal("101.5")

    sell_decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.SELL,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("100"),
        current_take_profit=Decimal("80"),
        candles=_sell_trailing_candles(),
        initial_stop_loss=Decimal("105"),
        is_be_reached=True,
    )
    assert sell_decision.action == "HOLD"
    assert sell_decision.trailing_triggered is True
    assert sell_decision.new_stop_loss == Decimal("98.5")
    assert sell_decision.last_swing_sl == Decimal("98.5")


# 7. Trailing Stop ne reculant jamais
def test_trailing_stop_never_moves_backward() -> None:
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=True,
        enable_dynamic_tp=False,
        low_volatility_threshold=Decimal("0"),
    )

    # BUY : pivot low = 101.5, mais SL actuel déjà à 103.0
    buy_decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("103"),
        current_take_profit=Decimal("120"),
        candles=_buy_trailing_candles(),
        initial_stop_loss=Decimal("95"),
        is_be_reached=True,
        last_swing_sl=Decimal("103"),
    )
    assert buy_decision.new_stop_loss is None
    assert not buy_decision.trailing_triggered
    assert buy_decision.last_swing_sl == Decimal("103")

    # SELL : pivot high = 98.5, mais SL actuel déjà à 97.0
    sell_decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.SELL,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("97"),
        current_take_profit=Decimal("80"),
        candles=_sell_trailing_candles(),
        initial_stop_loss=Decimal("105"),
        is_be_reached=True,
        last_swing_sl=Decimal("97"),
    )
    assert sell_decision.new_stop_loss is None
    assert not sell_decision.trailing_triggered
    assert sell_decision.last_swing_sl == Decimal("97")


# 8. Dynamic TP BUY
def test_dynamic_tp_buy_extends_take_profit() -> None:
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=False,
        enable_dynamic_tp=True,
    )
    candles = _buy_dynamic_tp_candles()
    decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("110"),
        candles=candles,
        is_be_reached=True,
    )
    # Le dernier high (109.5) < TP actuel (110), donc pas de sortie prématurée.
    assert decision.action == "HOLD"
    assert decision.dynamic_tp_triggered is True
    assert decision.new_take_profit is not None
    assert Decimal("110") < decision.new_take_profit <= Decimal("118")


# 9. Dynamic TP SELL
def test_dynamic_tp_sell_extends_take_profit() -> None:
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=False,
        enable_dynamic_tp=True,
    )
    candles = _sell_dynamic_tp_candles()
    decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.SELL,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("105"),
        current_take_profit=Decimal("90"),
        candles=candles,
        is_be_reached=True,
    )
    assert decision.action == "HOLD"
    assert decision.dynamic_tp_triggered is True
    assert decision.new_take_profit is not None
    assert Decimal("82") <= decision.new_take_profit < Decimal("90")


# 10. Dynamic TP ne reculant jamais
def test_dynamic_tp_never_moves_backward() -> None:
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=False,
        enable_dynamic_tp=True,
    )

    buy_decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("125"),  # > pivot high 118
        candles=_buy_dynamic_tp_candles(),
        is_be_reached=True,
    )
    assert buy_decision.new_take_profit is None
    assert not buy_decision.dynamic_tp_triggered

    sell_decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.SELL,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("105"),
        current_take_profit=Decimal("75"),  # < pivot low 82
        candles=_sell_dynamic_tp_candles(),
        is_be_reached=True,
    )
    assert sell_decision.new_take_profit is None
    assert not sell_decision.dynamic_tp_triggered


# 11. Dynamic TP désactivé indépendamment (défaut D1)
def test_dynamic_tp_disabled_by_default_and_independently() -> None:
    default_dyn = TpSlPolicySnapshot.dynamic()
    assert default_dyn.enable_break_even is True
    assert default_dyn.enable_trailing_stop is True
    assert default_dyn.enable_dynamic_tp is False

    decision = TpSlPolicyEvaluator.evaluate(
        policy=default_dyn,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("110"),
        candles=_buy_dynamic_tp_candles(),
        is_be_reached=True,
    )
    assert decision.new_take_profit is None
    assert not decision.dynamic_tp_triggered


# 12. Trailing activé sans Break-Even : configuration rejetée (D2)
def test_trailing_without_break_even_is_rejected() -> None:
    with pytest.raises(ValueError, match="Break-Even"):
        TpSlPolicySnapshot(
            mode=TpSlMode.DYNAMIC,
            enable_break_even=False,
            enable_trailing_stop=True,
            enable_dynamic_tp=False,
        )


# 13. SL et TP touchés simultanément : STOP_LOSS prioritaire
def test_same_candle_sl_and_tp_prioritizes_stop_loss() -> None:
    policy = TpSlPolicySnapshot.dynamic()
    whipsaw = [FakeCandle(100.0, 120.0, 80.0, 100.0)]

    buy_decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("115"),
        candles=whipsaw,
    )
    assert buy_decision.action == "STOP_LOSS"
    assert buy_decision.exit_reason == TpSlExitReason.STOP_LOSS
    assert buy_decision.exit_price == Decimal("95")

    sell_decision = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.SELL,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("105"),
        current_take_profit=Decimal("85"),
        candles=whipsaw,
    )
    assert sell_decision.action == "STOP_LOSS"
    assert sell_decision.exit_reason == TpSlExitReason.STOP_LOSS
    assert sell_decision.exit_price == Decimal("105")


# 14. Validation des valeurs Decimal (refus float/bool/NaN/<=0)
def test_decimal_validation_rejects_invalid_types_and_values() -> None:
    policy = TpSlPolicySnapshot.fixed()
    candles = _flat_candles(100.0, 1)

    with pytest.raises(ValueError, match="float"):
        TpSlPolicyEvaluator.evaluate(
            policy=policy,
            side=TradeSide.BUY,
            entry_price=100.0,  # type: ignore[arg-type]
            current_stop_loss=Decimal("95"),
            current_take_profit=Decimal("110"),
            candles=candles,
        )

    with pytest.raises(ValueError, match="fini"):
        TpSlPolicyEvaluator.evaluate(
            policy=policy,
            side=TradeSide.BUY,
            entry_price=Decimal("NaN"),
            current_stop_loss=Decimal("95"),
            current_take_profit=Decimal("110"),
            candles=candles,
        )

    with pytest.raises(ValueError, match="strictement positif"):
        TpSlPolicyEvaluator.evaluate(
            policy=policy,
            side=TradeSide.BUY,
            entry_price=Decimal("100"),
            current_stop_loss=Decimal("0"),
            current_take_profit=Decimal("110"),
            candles=candles,
        )

    with pytest.raises(ValueError, match="float"):
        TpSlPolicySnapshot(
            mode=TpSlMode.DYNAMIC,
            enable_break_even=True,
            break_even_r_multiple=1.5,  # type: ignore[arg-type]
        )


# 15. Validation des configurations incohérentes & fallback JSON NULL (D4)
def test_inconsistent_configs_and_null_snapshot_fallback() -> None:
    with pytest.raises(ValueError, match="FIXED"):
        TpSlPolicySnapshot(mode=TpSlMode.FIXED, enable_break_even=True)

    with pytest.raises(ValueError, match="FIXED"):
        TpSlPolicySnapshot(mode=TpSlMode.FIXED, enable_dynamic_tp=True)

    with pytest.raises(ValueError, match="strictement positif"):
        TpSlPolicySnapshot(
            mode=TpSlMode.DYNAMIC,
            enable_break_even=True,
            break_even_r_multiple=Decimal("0"),
        )

    with pytest.raises(ValueError, match="trailing_pivot_window"):
        TpSlPolicySnapshot(
            mode=TpSlMode.DYNAMIC,
            enable_break_even=True,
            trailing_pivot_window=0,
        )

    # D4 : NULL ou chaîne vide => fallback FIXED
    assert TpSlPolicySnapshot.from_json(None) == TpSlPolicySnapshot.fixed()
    assert TpSlPolicySnapshot.from_json("   ") == TpSlPolicySnapshot.fixed()

    # Round-trip JSON déterministe
    original = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=True,
        enable_dynamic_tp=True,
        break_even_r_multiple=Decimal("1.25"),
    )
    assert TpSlPolicySnapshot.from_json(original.to_json()) == original


# 16. Cas limites supplémentaires : bougies vides, TAKE_PROFIT, BE configurable
def test_edge_cases_empty_candles_take_profit_and_custom_r() -> None:
    policy = TpSlPolicySnapshot.dynamic(
        enable_break_even=True,
        enable_trailing_stop=False,
        break_even_r_multiple=Decimal("2"),
    )

    empty = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("120"),
        candles=[],
    )
    assert empty.action == "HOLD"

    # +1R atteint (close=105), mais seuil configuré à +2R (110) => pas encore de BE
    no_be = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("120"),
        candles=[FakeCandle(100.0, 106.0, 100.0, 105.0)],
    )
    assert no_be.new_stop_loss is None
    assert not no_be.is_be_reached

    # +2R atteint (close=110) => BE déclenché
    be = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("120"),
        candles=[FakeCandle(105.0, 111.0, 104.0, 110.0)],
    )
    assert be.new_stop_loss == Decimal("100")
    assert be.is_be_reached is True

    # Sortie TAKE_PROFIT (BUY)
    tp_hit = TpSlPolicyEvaluator.evaluate(
        policy=policy,
        side=TradeSide.BUY,
        entry_price=Decimal("100"),
        current_stop_loss=Decimal("95"),
        current_take_profit=Decimal("115"),
        candles=[FakeCandle(110.0, 116.0, 109.0, 114.0)],
    )
    assert tp_hit.action == "TAKE_PROFIT"
    assert tp_hit.exit_reason == TpSlExitReason.TAKE_PROFIT
    assert tp_hit.exit_price == Decimal("115")
