from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from core.models.slot import Slot
    from strategy.models import Trade


class PositionsView(tuple):
    """
    Vue immuable sur les positions ouvertes.

    Supporte l'itération directe (tuple) ainsi que la méthode .items()
    pour assurer la rétro-compatibilité avec les appelants existants.
    """

    def items(self) -> list[tuple[str, Trade]]:
        return [(t.symbol, t) for t in self]


class PositionManager:
    """
    Gère les positions ouvertes en mémoire.

    Supporte l'architecture multi-slots et permet la coexistence de
    plusieurs positions par slot et/ou par symbole.
    """

    def __init__(self) -> None:
        self._positions: list[Trade] = []

    def _matches_slot(self, trade: Trade, slot: Slot | str) -> bool:
        if trade.slot is None:
            return False
        if isinstance(slot, str):
            return (
                getattr(trade.slot, "slot_id", None) == slot
                or str(trade.slot) == slot
            )
        return trade.slot == slot

    def add(
        self,
        trade: Trade | None = None,
        *,
        symbol: str | None = None,
        position: Trade | None = None,
    ) -> None:
        """
        Ajoute une position ouverte.
        """
        target_trade = trade or position
        if target_trade is None:
            raise ValueError("Un objet Trade doit être fourni.")

        if target_trade not in self._positions:
            self._positions.append(target_trade)

    def get(
        self,
        *,
        slot: Slot | str | None = None,
        symbol: str | None = None,
        trade_id: str | None = None,
    ) -> Trade | None:
        """
        Retourne une position correspondant aux critères.
        """
        for t in self._positions:
            if trade_id is not None and getattr(t, "id", None) != trade_id:
                continue
            if slot is not None and not self._matches_slot(t, slot):
                continue
            if symbol is not None and t.symbol != symbol:
                continue
            return t
        return None

    def remove(
        self,
        target: Trade | str | None = None,
        *,
        symbol: str | None = None,
        slot: Slot | str | None = None,
        position: Trade | None = None,
    ) -> None:
        """
        Supprime une position ouverte.
        """
        target_trade = position if position is not None else (target if not isinstance(target, str) else None)

        if target_trade is not None:
            self._positions = [
                t for t in self._positions if t is not target_trade and t != target_trade
            ]
            return

        target_symbol = symbol or (target if isinstance(target, str) else None)
        if target_symbol is not None:
            new_positions = []
            removed = False
            for t in self._positions:
                match_sym = (t.symbol == target_symbol)
                match_slot = (slot is None or self._matches_slot(t, slot))
                if match_sym and match_slot and not removed:
                    removed = True
                else:
                    new_positions.append(t)
            self._positions = new_positions

    def exists(
        self,
        arg: Slot | str | None = None,
        *,
        slot: Slot | str | None = None,
        symbol: str | None = None,
        trade: Trade | None = None,
    ) -> bool:
        """
        Vérifie si une position existe selon les critères donnés.
        """
        if trade is not None:
            return trade in self._positions

        target_slot = slot
        target_symbol = symbol

        if arg is not None:
            if not isinstance(arg, str):
                target_slot = arg
            else:
                if target_slot is None and target_symbol is None:
                    target_symbol = arg

        for t in self._positions:
            if target_slot is not None and not self._matches_slot(t, target_slot):
                continue
            if target_symbol is not None and t.symbol != target_symbol:
                continue
            return True

        return False

    def all(self) -> PositionsView:
        """
        Retourne toutes les positions ouvertes sous forme d'une vue immuable.
        """
        return PositionsView(self._positions)

    def all_for_slot(self, slot: Slot | str) -> PositionsView:
        """
        Retourne les positions ouvertes appartenant à un slot donné.
        """
        return PositionsView([t for t in self._positions if self._matches_slot(t, slot)])

    def all_for_symbol(self, symbol: str) -> PositionsView:
        """
        Retourne les positions ouvertes ayant un symbole donné.
        """
        return PositionsView([t for t in self._positions if t.symbol == symbol])

    def count(self) -> int:
        """
        Retourne le nombre total de positions ouvertes.
        """
        return len(self._positions)

    def count_for_slot(self, slot: Slot | str) -> int:
        """
        Retourne le nombre de positions ouvertes appartenant à un slot donné.
        """
        return sum(1 for t in self._positions if self._matches_slot(t, slot))

    def clear(self) -> None:
        """
        Supprime toutes les positions.
        """
        self._positions.clear()