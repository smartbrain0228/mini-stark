"""
take_profit/validator.py

Validation des résultats produits par
le moteur de Take Profit Dynamique.
"""

from __future__ import annotations

from risk_management.take_profit.results import (
    TakeProfitAction,
    TakeProfitResult,
)


class TakeProfitValidationError(ValueError):
    """Résultat du TP dynamique invalide."""


def validate(result: TakeProfitResult) -> None:
    """
    Vérifie qu'un TakeProfitResult est cohérent.

    Raises:
        TakeProfitValidationError:
            Si le résultat est invalide.
    """

    match result.action:

        case TakeProfitAction.HOLD:

            if result.new_take_profit is not None:
                raise TakeProfitValidationError(
                    "HOLD ne peut pas définir un nouveau TP."
                )

        case TakeProfitAction.UPDATE_TP:

            if result.new_take_profit is None:
                raise TakeProfitValidationError(
                    "UPDATE_TP nécessite un nouveau TP."
                )

        case TakeProfitAction.CLOSE_POSITION:

            if result.new_take_profit is not None:
                raise TakeProfitValidationError(
                    "CLOSE_POSITION ne peut pas définir un nouveau TP."
                )

        case _:

            raise TakeProfitValidationError(
                f"Action inconnue : {result.action!r}"
            )
