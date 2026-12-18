"""
api/services/io_runner.py

Exécuteur I/O borné pour les opérations synchrones (threadées) et asynchrones de l'API (Lot E6.2.1).

Problème résolu :
`asyncio.wait_for(asyncio.to_thread(...), timeout=...)` n'interrompt pas le thread OS sous-jacent
lorsqu'un timeout survient. Si le sémaphore est libéré dans un bloc `async with semaphore:`
dès l'expiration de `wait_for()`, une nouvelle requête peut démarrer un nouveau thread alors
que le précédent tourne encore, violant la limite réelle de concurrence.

Garanties de `BoundedThreadedIoRunner` :
1. Le sémaphore n'est acquis qu'après vérification de la file d'attente bornée (`max_waiting_reads`)
   et avec un timeout strict.
2. Une fois le thread lancé dans le `ThreadPoolExecutor` dédié (`max_workers=max_concurrent_reads`),
   l'attente de l'appelant utilise `asyncio.shield(io_future)` : en cas de timeout, l'appelant
   reçoit immédiatement `ApiReadTimeoutError` sans prétendre que le thread a été tué.
3. Le sémaphore n'est libéré QUE dans le callback `io_future.add_done_callback(...)`, c'est-à-dire
   exclusivement lorsque le thread OS (ou la tâche sous-jacente) est réellement terminé.
4. Aucune tâche ne s'accumule dans la file interne du `ThreadPoolExecutor` car la soumission
   au pool n'a lieu qu'après acquisition effective d'un permis du sémaphore.
5. Fermeture propre du pool via `close()` / `aclose()`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
import functools
import time
from typing import Any, TypeVar

T = TypeVar("T")


class ApiReadTimeoutError(TimeoutError):
    """Levée lorsqu'une opération de lecture API dépasse le délai maximal ou que la file I/O est saturée."""

    def __init__(
        self,
        operation: str,
        timeout_sec: float,
        *,
        reason: str = "timeout",
    ) -> None:
        if reason == "queue_full":
            msg = (
                f"Limite de requêtes I/O en attente atteinte lors de '{operation}' "
                f"(timeout={timeout_sec:.2f}s)."
            )
        else:
            msg = (
                f"Délai d'attente dépassé ({timeout_sec:.2f}s) lors de la lecture '{operation}'."
            )
        super().__init__(msg)
        self.operation = operation
        self.timeout_sec = float(timeout_sec)
        self.reason = reason


class BoundedThreadedIoRunner:
    """
    Gestionnaire d'exécution I/O borné garantissant que le nombre d'opérations
    synchrones/threadées actives ne dépasse jamais `max_concurrent_reads`, même après
    un ou plusieurs timeouts `asyncio.wait_for`.
    """

    def __init__(
        self,
        *,
        max_concurrent_reads: int = 4,
        read_timeout_sec: float = 8.0,
        max_waiting_reads: int | None = None,
        semaphore: asyncio.Semaphore | None = None,
        thread_name_prefix: str = "stark-api-read-io",
    ) -> None:
        self._max_concurrent_reads = max(1, int(max_concurrent_reads))
        self._read_timeout_sec = max(0.01, float(read_timeout_sec))
        default_max_waiting = max(8, self._max_concurrent_reads * 4)
        self._max_waiting_reads = (
            max(0, int(max_waiting_reads))
            if max_waiting_reads is not None
            else default_max_waiting
        )
        self._semaphore = (
            semaphore
            if semaphore is not None
            else asyncio.Semaphore(self._max_concurrent_reads)
        )
        self._executor = ThreadPoolExecutor(
            max_workers=self._max_concurrent_reads,
            thread_name_prefix=thread_name_prefix,
        )

        self._active_count: int = 0
        self._waiting_count: int = 0
        self._timed_out_active_count: int = 0
        self._max_active_seen: int = 0
        self._total_timeouts: int = 0
        self._total_rejected_waiters: int = 0
        self._closed: bool = False
        self._idle_event = asyncio.Event()
        self._idle_event.set()

    @property
    def max_concurrent_reads(self) -> int:
        return self._max_concurrent_reads

    @property
    def read_timeout_sec(self) -> float:
        return self._read_timeout_sec

    @property
    def max_waiting_reads(self) -> int:
        return self._max_waiting_reads

    @property
    def active_count(self) -> int:
        """Nombre d'opérations détenant actuellement un slot (y compris celles ayant expiré côté HTTP)."""
        return self._active_count

    @property
    def waiting_count(self) -> int:
        """Nombre de requêtes en attente d'un slot libre sur le sémaphore."""
        return self._waiting_count

    @property
    def timed_out_active_count(self) -> int:
        """Nombre de threads/tâches encore actifs en arrière-plan après un timeout retourné à l'appelant."""
        return self._timed_out_active_count

    @property
    def available_slots(self) -> int:
        """Nombre de slots de concurrence immédiatement disponibles."""
        return max(0, self._max_concurrent_reads - self._active_count)

    @property
    def max_active_seen(self) -> int:
        """Pic historique d'opérations simultanément actives."""
        return self._max_active_seen

    @property
    def total_timeouts(self) -> int:
        """Nombre total de timeouts (attente sémaphore, exécution ou file pleine)."""
        return self._total_timeouts

    @property
    def total_rejected_waiters(self) -> int:
        """Nombre de requêtes rejetées immédiatement car `waiting_count >= max_waiting_reads`."""
        return self._total_rejected_waiters

    @property
    def is_closed(self) -> bool:
        return self._closed

    async def _acquire_slot(
        self,
        operation_name: str,
        effective_timeout: float,
    ) -> float:
        """
        Acquiert un slot du sémaphore dans la limite de `effective_timeout` et `max_waiting_reads`.
        Retourne le budget de temps restant (en secondes) pour l'exécution.
        """
        if self._closed:
            raise ApiReadTimeoutError(
                operation=operation_name,
                timeout_sec=effective_timeout,
                reason="runner_closed",
            )

        if self._semaphore.locked() and self._waiting_count >= self._max_waiting_reads:
            self._total_timeouts += 1
            self._total_rejected_waiters += 1
            raise ApiReadTimeoutError(
                operation=operation_name,
                timeout_sec=effective_timeout,
                reason="queue_full",
            )

        start_mono = time.monotonic()
        self._waiting_count += 1
        self._idle_event.clear()
        try:
            await asyncio.wait_for(
                self._semaphore.acquire(),
                timeout=effective_timeout,
            )
        except asyncio.TimeoutError as exc:
            self._total_timeouts += 1
            raise ApiReadTimeoutError(
                operation=operation_name,
                timeout_sec=effective_timeout,
                reason="acquire_timeout",
            ) from exc
        finally:
            self._waiting_count = max(0, self._waiting_count - 1)
            if self._active_count == 0 and self._waiting_count == 0:
                self._idle_event.set()

        elapsed = time.monotonic() - start_mono
        return max(0.001, effective_timeout - elapsed)

    def _attach_lifecycle_and_release(
        self,
        fut: asyncio.Future[Any],
    ) -> Callable[[], None]:
        """
        Incrémente les compteurs d'activité et attache le callback de libération
        du sémaphore à la fin réelle de `fut`.
        Retourne une fonction `mark_timed_out()` à appeler si `wait_for` expire.
        """
        self._active_count += 1
        if self._active_count > self._max_active_seen:
            self._max_active_seen = self._active_count
        self._idle_event.clear()

        callback_executed = False
        timed_out_flag = False

        def _on_done(done_fut: asyncio.Future[Any]) -> None:
            nonlocal callback_executed, timed_out_flag
            callback_executed = True
            if not done_fut.cancelled():
                try:
                    _ = done_fut.exception()
                except Exception:
                    pass
            if timed_out_flag:
                self._timed_out_active_count = max(0, self._timed_out_active_count - 1)
            self._active_count = max(0, self._active_count - 1)
            self._semaphore.release()
            if self._active_count == 0 and self._waiting_count == 0:
                self._idle_event.set()

        fut.add_done_callback(_on_done)

        def _mark_timed_out() -> None:
            nonlocal timed_out_flag
            self._total_timeouts += 1
            if not callback_executed:
                timed_out_flag = True
                self._timed_out_active_count += 1

        return _mark_timed_out

    async def run_sync(
        self,
        operation_name: str,
        func: Callable[..., T],
        *args: Any,
        timeout_sec: float | None = None,
        **kwargs: Any,
    ) -> T:
        """
        Exécute une fonction synchrone dans le `ThreadPoolExecutor` dédié en conservant
        le slot du sémaphore jusqu'à la fin effective du thread OS.
        """
        effective_timeout = max(
            0.01,
            float(timeout_sec) if timeout_sec is not None else self._read_timeout_sec,
        )
        remaining_timeout = await self._acquire_slot(operation_name, effective_timeout)

        loop = asyncio.get_running_loop()
        call = functools.partial(func, *args, **kwargs)
        try:
            io_future = loop.run_in_executor(self._executor, call)
        except Exception:
            self._semaphore.release()
            if self._active_count == 0 and self._waiting_count == 0:
                self._idle_event.set()
            raise

        mark_timed_out = self._attach_lifecycle_and_release(io_future)

        try:
            return await asyncio.wait_for(
                asyncio.shield(io_future),
                timeout=remaining_timeout,
            )
        except asyncio.TimeoutError as exc:
            mark_timed_out()
            raise ApiReadTimeoutError(
                operation=operation_name,
                timeout_sec=effective_timeout,
                reason="execution_timeout",
            ) from exc

    async def run_async(
        self,
        operation_name: str,
        coro_factory: Callable[[], Awaitable[T]],
        *,
        timeout_sec: float | None = None,
    ) -> T:
        """
        Exécute une coroutine (pouvant elle-même lancer des opérations I/O threadées)
        en conservant le slot du sémaphore jusqu'à la fin effective de la tâche.
        """
        effective_timeout = max(
            0.01,
            float(timeout_sec) if timeout_sec is not None else self._read_timeout_sec,
        )
        remaining_timeout = await self._acquire_slot(operation_name, effective_timeout)

        try:
            task: asyncio.Task[T] = asyncio.create_task(coro_factory())
        except Exception:
            self._semaphore.release()
            if self._active_count == 0 and self._waiting_count == 0:
                self._idle_event.set()
            raise

        mark_timed_out = self._attach_lifecycle_and_release(task)

        try:
            return await asyncio.wait_for(
                asyncio.shield(task),
                timeout=remaining_timeout,
            )
        except asyncio.TimeoutError as exc:
            mark_timed_out()
            raise ApiReadTimeoutError(
                operation=operation_name,
                timeout_sec=effective_timeout,
                reason="execution_timeout",
            ) from exc

    async def wait_for_idle(self, timeout_sec: float = 5.0) -> bool:
        """
        Attend que toutes les opérations actives et en attente soient terminées.
        Retourne `True` si le runner est devenu inactif, `False` si le délai a expiré.
        """
        if self._active_count == 0 and self._waiting_count == 0:
            return True
        try:
            await asyncio.wait_for(self._idle_event.wait(), timeout=max(0.01, float(timeout_sec)))
            return True
        except asyncio.TimeoutError:
            return False

    def close(self, *, wait: bool = False) -> None:
        """Ferme immédiatement le `ThreadPoolExecutor` dédié."""
        if self._closed:
            return
        self._closed = True
        self._executor.shutdown(wait=wait, cancel_futures=True)

    async def aclose(self, *, wait_timeout_sec: float = 2.0) -> None:
        """Attend brièvement la fin des opérations en cours puis ferme le `ThreadPoolExecutor`."""
        if self._closed:
            return
        if (self._active_count > 0 or self._waiting_count > 0) and wait_timeout_sec > 0:
            await self.wait_for_idle(timeout_sec=wait_timeout_sec)
        self.close(wait=False)
