"""
core/event_dispatcher.py

Distribue les événements entre les différents modules du bot.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Awaitable, Callable
from typing import Any

EventHandler = Callable[[Any], Awaitable[None]]


class EventDispatcher:
    """
    Bus d'événements asynchrone.
    """

    def __init__(self) -> None:
        self._handlers: dict[str, list[EventHandler]] = defaultdict(list)

    def subscribe(
        self,
        event_name: str,
        handler: EventHandler,
    ) -> None:
        """
        Abonne un gestionnaire à un événement.
        """

        if handler not in self._handlers[event_name]:
            self._handlers[event_name].append(handler)

    def unsubscribe(
        self,
        event_name: str,
        handler: EventHandler,
    ) -> None:
        """
        Désabonne un gestionnaire.
        """

        if handler in self._handlers[event_name]:
            self._handlers[event_name].remove(handler)

    async def publish(
        self,
        event_name: str,
        data: Any = None,
    ) -> None:
        """
        Publie un événement à tous les abonnés.
        """

        for handler in self._handlers[event_name]:
            await handler(data)

    def clear(self) -> None:
        """
        Supprime tous les abonnements.
        """

        self._handlers.clear()