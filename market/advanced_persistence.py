"""
market/advanced_persistence.py

File d'attente bornée et worker asynchrone (Lot D1.5) pour la persistance des données avancées :
- `put_nowait()` strict : ne bloque jamais le flux temps réel `OkxPythonMarketDataClient`.
- Priorité stricte des Liquidations > Funding Rate > Open Interest.
- Échantillonnage configurable Open Interest (`oi_persist_interval_sec=30s` par défaut).
- Déduplication mémoire des Funding Rates inchangés.
- Écriture SQLite WAL atomique par batch, puis synchronisation asynchrone Supabase avec backoff exponentiel.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
from collections import deque
from typing import Any

from storage.advanced_market import AdvancedMarketRepository

logger = logging.getLogger(__name__)


class AdvancedPersistenceWorker:
    """
    Orchestre la mise en file bornée, le throttling OI, l'écriture SQLite WAL
    et la synchronisation asynchrone par batch vers Supabase.
    """

    def __init__(
        self,
        *,
        repository: AdvancedMarketRepository,
        queue_size: int = 2048,
        oi_persist_interval_sec: float = 30.0,
        retention_days: int = 7,
        batch_size: int = 100,
        flush_interval_sec: float = 0.25,
        sync_interval_sec: float = 5.0,
        sync_initial_backoff_sec: float = 2.0,
        sync_max_backoff_sec: float = 60.0,
        sqlite_retry_initial_backoff_sec: float = 0.25,
        sqlite_retry_max_backoff_sec: float = 10.0,
        local_purge_interval_sec: float = 3600.0,
    ) -> None:
        self._repo = repository
        total_cap = max(16, int(queue_size))
        # Capacité réservée prioritaire pour Liquidations & Funding Rates
        liq_cap = max(8, total_cap // 4)
        fr_cap = max(8, total_cap // 4)
        oi_cap = max(8, total_cap - liq_cap - fr_cap)

        self._liq_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=liq_cap)
        self._liq_spill: deque[dict[str, Any]] = deque(maxlen=512)
        self._fr_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=fr_cap)
        self._oi_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=oi_cap)

        self._oi_interval_ms = max(0, int(float(oi_persist_interval_sec) * 1000))
        self._retention_days = max(1, int(retention_days))
        self._batch_size = max(1, int(batch_size))
        self._flush_interval_sec = float(flush_interval_sec)
        self._sync_interval_sec = float(sync_interval_sec)
        self._sync_initial_backoff_sec = float(sync_initial_backoff_sec)
        self._sync_max_backoff_sec = float(sync_max_backoff_sec)
        self._sqlite_retry_initial_backoff_sec = max(0.01, float(sqlite_retry_initial_backoff_sec))
        self._sqlite_retry_max_backoff_sec = max(self._sqlite_retry_initial_backoff_sec, float(sqlite_retry_max_backoff_sec))
        self._local_purge_interval_sec = max(0.05, float(local_purge_interval_sec))

        self._last_oi_persisted_ms: dict[tuple[str, str], int] = {}
        self._last_fr_signature: dict[tuple[str, str], tuple[Any, ...]] = {}
        self._pending_retry_batch: tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]] | None = None

        # Métriques observables
        self.oi_throttled_count: int = 0
        self.oi_dropped_count: int = 0
        self.fr_deduped_count: int = 0
        self.fr_dropped_count: int = 0
        self.liquidation_spill_count: int = 0
        self.liquidation_evicted_count: int = 0
        self.liquidation_overflow_alerts: int = 0
        self.liquidation_spill_high_watermark: int = 0
        self.sqlite_batches_written: int = 0
        self.sqlite_write_errors: int = 0
        self.sqlite_retry_count: int = 0
        self.sqlite_consecutive_errors: int = 0
        self.sqlite_corrupted_rows_dropped: int = 0
        self.supabase_sync_errors: int = 0
        self.consecutive_sync_failures: int = 0

        self._running = False
        self._worker_task: asyncio.Task[None] | None = None
        self._sync_task: asyncio.Task[None] | None = None
        self._local_purge_task: asyncio.Task[None] | None = None
        self._wake_event = asyncio.Event()

    @property
    def is_running(self) -> bool:
        return self._running

    async def start(self) -> None:
        if self._running:
            return
        await self._repo.initialize()
        self._running = True
        self._worker_task = asyncio.create_task(
            self._sqlite_writer_loop(),
            name="AdvancedPersistenceWorker-SQLite",
        )
        if self._repo.has_supabase_client:
            self._sync_task = asyncio.create_task(
                self._supabase_sync_loop(),
                name="AdvancedPersistenceWorker-Supabase",
            )
            self._local_purge_task = None
        else:
            self._sync_task = None
            self._local_purge_task = asyncio.create_task(
                self._local_retention_loop(),
                name="AdvancedPersistenceWorker-LocalRetention",
            )
        logger.info("AdvancedPersistenceWorker démarré.")

    async def stop(self, *, drain_timeout_sec: float = 3.0) -> None:
        if not self._running and self._worker_task is None:
            return
        self._running = False
        self._wake_event.set()

        if self._worker_task is not None:
            try:
                await asyncio.wait_for(self._worker_task, timeout=drain_timeout_sec)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._worker_task.cancel()
                try:
                    await self._worker_task
                except asyncio.CancelledError:
                    pass
            self._worker_task = None

        # Vidage final synchrone de sécurité vers SQLite avant fermeture
        try:
            await asyncio.wait_for(self._drain_to_sqlite(), timeout=2.0)
        except Exception as exc:
            logger.warning("Vidage final SQLite incomplet lors de l'arrêt : %s", exc)

        for bg_task in (self._sync_task, self._local_purge_task):
            if bg_task is not None:
                bg_task.cancel()
                try:
                    await bg_task
                except asyncio.CancelledError:
                    pass
        self._sync_task = None
        self._local_purge_task = None

        await self._repo.close()
        logger.info("AdvancedPersistenceWorker arrêté proprement.")

    # ==========================================================
    # Ingestion non-bloquante (`put_nowait`) avec priorité & throttling
    # ==========================================================

    def enqueue_event(
        self,
        event_type: str,
        payload: dict[str, Any],
        exchange_ts_ms: int | None = None,
        received_ts_ms: int | None = None,
    ) -> bool:
        """
        Enfile un événement avancé de manière strictement non bloquante (`put_nowait`).
        Retourne `True` s'il a été accepté en file/spill, `False` si filtré/throttlé/droppé.
        """
        if not self._running:
            return False

        mt = str(payload.get("market_type") or "FUTURES").strip().upper()
        if mt == "SWAP":
            mt = "FUTURES"
        sym = str(payload.get("symbol") or "").strip().upper()
        if not sym:
            return False

        now_ms = int(time.time() * 1000)
        ex_ts = int(exchange_ts_ms or payload.get("exchange_ts_ms") or payload.get("funding_time_ms") or 0)
        rx_ts = int(received_ts_ms or payload.get("received_ts_ms") or now_ms)
        if ex_ts <= 0:
            return False

        record = dict(payload)
        record["market_type"] = mt
        record["symbol"] = sym
        record["exchange_ts_ms"] = ex_ts
        record["received_ts_ms"] = rx_ts

        if event_type == "LiquidationOccurred":
            return self._enqueue_liquidation(record)
        if event_type == "FundingRateUpdated":
            return self._enqueue_funding_rate(mt, sym, record)
        if event_type == "OpenInterestUpdated":
            return self._enqueue_open_interest(mt, sym, ex_ts, record)
        return False

    def _enqueue_liquidation(self, record: dict[str, Any]) -> bool:
        try:
            self._liq_queue.put_nowait(record)
            self._wake_event.set()
            return True
        except asyncio.QueueFull:
            # Voie de secours bornée : éviction explicite et tracée si pleine
            max_spill = self._liq_spill.maxlen or 512
            if len(self._liq_spill) >= max_spill:
                evicted = self._liq_spill.popleft()
                self.liquidation_evicted_count += 1
                self.liquidation_overflow_alerts += 1
                logger.error(
                    "ALERTE CRITIQUE : saturation complète de la file + spill des liquidations "
                    "(alerts=%s, evicted=%s, symbol=%s, exchange_ts_ms=%s).",
                    self.liquidation_overflow_alerts,
                    self.liquidation_evicted_count,
                    evicted.get("symbol"),
                    evicted.get("exchange_ts_ms"),
                )
            self._liq_spill.append(record)
            self.liquidation_spill_count += 1
            if len(self._liq_spill) > self.liquidation_spill_high_watermark:
                self.liquidation_spill_high_watermark = len(self._liq_spill)
            self._wake_event.set()
            return True

    def _enqueue_funding_rate(self, mt: str, sym: str, record: dict[str, Any]) -> bool:
        sig = (
            record.get("funding_rate"),
            record.get("funding_time_ms"),
            record.get("next_funding_rate"),
            record.get("next_funding_time_ms"),
        )
        key = (mt, sym)
        if self._last_fr_signature.get(key) == sig:
            self.fr_deduped_count += 1
            return False
        try:
            self._fr_queue.put_nowait(record)
            self._last_fr_signature[key] = sig
            self._wake_event.set()
            return True
        except asyncio.QueueFull:
            self.fr_dropped_count += 1
            logger.warning("File FundingRate pleine ; événement ignoré (dropped=%s).", self.fr_dropped_count)
            return False

    def _enqueue_open_interest(self, mt: str, sym: str, ex_ts: int, record: dict[str, Any]) -> bool:
        key = (mt, sym)
        if self._oi_interval_ms > 0:
            last_ts = self._last_oi_persisted_ms.get(key)
            if last_ts is not None and (ex_ts - last_ts) < self._oi_interval_ms:
                self.oi_throttled_count += 1
                return False
        try:
            self._oi_queue.put_nowait(record)
            self._last_oi_persisted_ms[key] = ex_ts
            self._wake_event.set()
            return True
        except asyncio.QueueFull:
            self.oi_dropped_count += 1
            logger.warning("File OpenInterest pleine ; mise à jour ignorée (dropped=%s).", self.oi_dropped_count)
            return False

    # ==========================================================
    # Boucles SQLite & Synchronisation Supabase
    # ==========================================================

    async def _sqlite_writer_loop(self) -> None:
        backoff = self._sqlite_retry_initial_backoff_sec
        while self._running:
            try:
                await asyncio.wait_for(self._wake_event.wait(), timeout=self._flush_interval_sec)
            except asyncio.TimeoutError:
                pass
            self._wake_event.clear()

            try:
                await self._drain_to_sqlite()
                self.sqlite_consecutive_errors = 0
                backoff = self._sqlite_retry_initial_backoff_sec
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.sqlite_write_errors += 1
                self.sqlite_consecutive_errors += 1
                self.sqlite_retry_count += 1
                logger.error(
                    "Erreur écriture SQLite dans AdvancedPersistenceWorker (tentative=%s, backoff=%.2fs) : %s",
                    self.sqlite_consecutive_errors,
                    backoff,
                    exc,
                )
                try:
                    await asyncio.sleep(backoff)
                except asyncio.CancelledError:
                    break
                backoff = min(self._sqlite_retry_max_backoff_sec, backoff * 2.0)

    async def _insert_row_by_row_fallback(
        self,
        ois: list[dict[str, Any]],
        frs: list[dict[str, Any]],
        liqs: list[dict[str, Any]],
    ) -> int:
        """Isole une ligne corrompue sans perdre les autres événements valides du batch."""
        written = 0
        for kind, rows in (("open_interest", ois), ("funding_rates", frs), ("liquidations", liqs)):
            for row in rows:
                try:
                    res = await self._repo.insert_batch(**{kind: [row]})
                    written += sum(res.values())
                except (KeyError, ValueError, TypeError) as row_exc:
                    self.sqlite_corrupted_rows_dropped += 1
                    logger.error("Ligne avancée corrompue ignorée (%s) : %s", kind, row_exc)
        return written

    async def _drain_to_sqlite(self) -> int:
        """
        Draine par ordre de priorité (Liquidations > Funding Rate > Open Interest) vers SQLite.
        Conserve `_pending_retry_batch` jusqu'à confirmation d'écriture SQLite pour éviter toute perte.
        """
        total_written = 0
        while True:
            if self._pending_retry_batch is not None:
                ois, frs, liqs = self._pending_retry_batch
            else:
                liqs = []
                frs = []
                ois = []

                # 1. Priorité absolue : Liquidations (FIFO strict : _liq_queue avant _liq_spill)
                while len(liqs) < self._batch_size:
                    try:
                        liqs.append(self._liq_queue.get_nowait())
                    except asyncio.QueueEmpty:
                        break
                while self._liq_spill and len(liqs) < self._batch_size:
                    liqs.append(self._liq_spill.popleft())
                if len(liqs) > 1:
                    liqs.sort(key=lambda r: int(r.get("exchange_ts_ms") or 0))

                # 2. Funding Rates
                while len(frs) < self._batch_size:
                    try:
                        frs.append(self._fr_queue.get_nowait())
                    except asyncio.QueueEmpty:
                        break

                # 3. Open Interest
                while len(ois) < self._batch_size:
                    try:
                        ois.append(self._oi_queue.get_nowait())
                    except asyncio.QueueEmpty:
                        break

                if not liqs and not frs and not ois:
                    break

                self._pending_retry_batch = (ois, frs, liqs)

            try:
                res = await self._repo.insert_batch(
                    open_interest=ois,
                    funding_rates=frs,
                    liquidations=liqs,
                )
                self._pending_retry_batch = None
                self.sqlite_batches_written += 1
                total_written += sum(res.values())
            except (KeyError, ValueError, TypeError) as data_exc:
                # Erreur de schéma non transitoire : isoler ligne par ligne pour sauver les lignes valides
                logger.warning("Batch contenant une donnée invalide (%s) ; passage en mode ligne par ligne.", data_exc)
                written = await self._insert_row_by_row_fallback(ois, frs, liqs)
                self._pending_retry_batch = None
                if written > 0:
                    self.sqlite_batches_written += 1
                    total_written += written
        return total_written

    async def _local_retention_loop(self) -> None:
        """Purge périodique locale lorsque Supabase est désactivé."""
        while self._running:
            try:
                await asyncio.sleep(self._local_purge_interval_sec)
                if not self._running:
                    break
                await self._repo.purge_local_expired(retention_days=self._retention_days)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Erreur purge rétention locale D1.6 : %s", exc)

    async def _supabase_sync_loop(self) -> None:
        backoff = self._sync_initial_backoff_sec
        while self._running:
            try:
                await asyncio.sleep(self._sync_interval_sec)
                if not self._running:
                    break
                await self._repo.sync_pending_to_supabase(batch_size=self._batch_size)
                await self._repo.purge_synced_older_than(retention_days=self._retention_days)
                self.consecutive_sync_failures = 0
                backoff = self._sync_initial_backoff_sec
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.supabase_sync_errors += 1
                self.consecutive_sync_failures += 1
                logger.warning(
                    "Échec synchronisation Supabase D1.5 (tentative=%s, backoff=%.1fs) : %s",
                    self.consecutive_sync_failures,
                    backoff,
                    exc,
                )
                try:
                    await asyncio.sleep(backoff)
                except asyncio.CancelledError:
                    break
                backoff = min(self._sync_max_backoff_sec, backoff * 2.0)
