"""Contrat de persistance Paper et implémentation mémoire pour l'étape 1.

Une implémentation Supabase séparée pourra reprendre exactement cette interface
après validation du schéma distant et de ses contraintes transactionnelles.
"""

from __future__ import annotations

from paper.models import VirtualBalance, VirtualOrder, VirtualPosition


class InMemoryPaperRepository:
    """Repository isolé du stockage réel, utile aux tests et au socle Paper."""

    def __init__(self, balance: VirtualBalance) -> None:
        self._balance = balance
        self._slot_balances: dict[str, VirtualBalance] = {}
        self._orders: dict[str, VirtualOrder] = {}
        self._orders_by_key: dict[str, str] = {}
        self._positions: dict[str, VirtualPosition] = {}

    def configure_slot_balance(self, slot_id: str, initial_balance) -> VirtualBalance:
        """Crée ou retourne un compte virtuel isolé `paper:<slot_id>` sans toucher à `paper-main`."""
        account_id = f"paper:{slot_id}"
        if slot_id not in self._slot_balances:
            self._slot_balances[slot_id] = VirtualBalance(
                initial_balance=initial_balance,
                account_id=account_id,
            )
        return self._slot_balances[slot_id]

    def has_slot_balance(self, slot_id: str) -> bool:
        return slot_id in self._slot_balances

    def balance(self, slot_id: str | None = None) -> VirtualBalance:
        if slot_id is not None and slot_id in self._slot_balances:
            return self._slot_balances[slot_id]
        return self._balance

    def create_order_if_absent(self, order: VirtualOrder) -> tuple[VirtualOrder, bool]:
        existing_id = self._orders_by_key.get(order.idempotency_key)
        if existing_id is not None:
            return self._orders[existing_id], False
        self._orders[order.id] = order
        self._orders_by_key[order.idempotency_key] = order.id
        return order, True

    def pending_orders(self, symbol: str | None = None) -> list[VirtualOrder]:
        return [
            order for order in self._orders.values()
            if order.status.value == "PENDING" and (symbol is None or order.symbol == symbol)
        ]

    def open_positions(self, symbol: str | None = None) -> list[VirtualPosition]:
        return [
            position for position in self._positions.values()
            if position.status.value == "OPEN" and (symbol is None or position.symbol == symbol)
        ]

    def closed_positions(self, slot_id: str | None = None) -> list[VirtualPosition]:
        return [
            position for position in self._positions.values()
            if position.status.value == "CLOSED" and (slot_id is None or position.slot_id == slot_id)
        ]

    def count_open_positions_for_slot(self, slot_id: str) -> int:
        return sum(
            1 for position in self._positions.values()
            if position.slot_id == slot_id and position.status.value == "OPEN"
        )

    def count_executed_trades_for_slot(self, slot_id: str) -> int:
        return sum(
            1 for position in self._positions.values()
            if position.slot_id == slot_id
        )

    def has_open_position_or_pending_order(
        self,
        *,
        slot_id: str,
        symbol: str,
        idempotency_key: str | None = None,
    ) -> bool:
        sym = symbol.upper()
        if any(
            pos.slot_id == slot_id and pos.symbol == sym and pos.status.value == "OPEN"
            for pos in self._positions.values()
        ):
            return True
        return any(
            order.slot_id == slot_id
            and order.symbol == sym
            and order.status.value == "PENDING"
            and (idempotency_key is None or order.idempotency_key != idempotency_key)
            for order in self._orders.values()
        )

    def add_position(self, position: VirtualPosition) -> None:
        self._positions[position.id] = position

    def recover(self) -> tuple[VirtualBalance, list[VirtualOrder], list[VirtualPosition]]:
        """Retourne l'état persistant abstrait, sans aucune consultation exchange."""
        return self._balance, self.pending_orders(), self.open_positions()
