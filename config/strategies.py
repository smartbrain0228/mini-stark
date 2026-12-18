"""
config/strategies.py

Liste officielle des stratégies disponibles.

Ce module est l'unique source de vérité concernant les stratégies
du bot. Il est utilisé par Telegram pour afficher le menu de
sélection et par le moteur de stratégie pour retrouver la stratégie
associée à un actif.

Exchange : Binance
"""

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class Strategy:
    """Représente une stratégie de trading."""

    id: int
    code: str
    name: str
    description: str


STRATEGIES: Final[tuple[Strategy, ...]] = (
    Strategy(
        id=1,
        code="strategy_1",
        name="Strategy_1",
        description="Liquidity + MSS + FVG",
    ),
    Strategy(
        id=2,
        code="strategy_2",
        name="Strategy_2",
        description="À définir",
    ),
    Strategy(
        id=3,
        code="strategy_3",
        name="Strategy_3",
        description="À définir",
    ),
    Strategy(
        id=4,
        code="strategy_4",
        name="Strategy_4",
        description="À définir",
    ),
    Strategy(
        id=5,
        code="strategy_5",
        name="Strategy_5",
        description="À définir",
    ),
)


STRATEGY_MAP: Final[dict[str, Strategy]] = {
    strategy.code: strategy for strategy in STRATEGIES
}


def get_all_strategies() -> tuple[Strategy, ...]:
    """Retourne toutes les stratégies dans leur ordre officiel."""
    return STRATEGIES


def get_strategy(code: str) -> Strategy:
    """
    Retourne une stratégie à partir de son code.

    Raises:
        KeyError: si le code n'existe pas.
    """
    return STRATEGY_MAP[code]