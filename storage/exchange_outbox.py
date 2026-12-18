"""
storage/exchange_outbox.py

Outbox SQLite WAL dédiée exclusivement à la résilience DEMO / LIVE (Lot E5-B.1.1).
- Complètement isolée de `data/paper_trading.db` et du moteur PAPER.
- Enregistre localement les événements CREATE / UPDATE / CLOSE / JOURNAL_UPSERT
  avant toute tentative distante vers Supabase.
- Worker asynchrone indépendant avec backoff exponentiel, ordre strict par trade,
  non-blocage inter-trades et rattrapage des trades CLOSED manquants dans `trade_journal`.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import sqlite3
from typing import Any, Callable, TypeVar
from uuid import uuid4

from storage.supabase import SUPABASE

_T = TypeVar("_T")

logger = logging.getLogger(__name__)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_iso(dt: datetime | None = None) -> str:
    d = dt or _utc_now()
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    else:
        d = d.astimezone(timezone.utc)
    return d.isoformat()


@dataclass(frozen=True, slots=True)
class OutboxEvent:
    id: int
    event_id: str
    client_trade_uid: str
    trading_mode: str
    event_type: str
    version: int
    payload: dict[str, Any]
    created_at: str
    retry_count: int
    next_retry_at: str
    status: str
    last_error: str | None


DEFAULT_EXCHANGE_OUTBOX_DB_PATH = "data/exchange_journal_outbox.db"


def ensure_exchange_lifecycle_schema(conn: sqlite3.Connection) -> None:
    """
    Crée de façon idempotente et non destructive les tables de persistance durable
    du cycle de vie des ordres et fills d'exchange (Lots OKX B2.2.4 & B2.4.3) dans
    `data/exchange_journal_outbox.db`, sans jamais altérer ni supprimer les données
    existantes de `exchange_sync_outbox`, `exchange_trade_id_map` ou des tables OKX.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS exchange_orders_lifecycle (
            internal_uid TEXT PRIMARY KEY,
            exchange TEXT NOT NULL CHECK (length(trim(exchange)) > 0),
            trading_mode TEXT NOT NULL CHECK (trading_mode IN ('demo', 'live')),
            inst_id TEXT NOT NULL CHECK (length(trim(inst_id)) > 0),
            ord_id TEXT NOT NULL DEFAULT '',
            cl_ord_id TEXT NOT NULL DEFAULT '',
            slot_id TEXT NOT NULL DEFAULT '',
            client_trade_uid TEXT NOT NULL DEFAULT '',
            algo_id TEXT NOT NULL DEFAULT '',
            attach_algo_cl_ord_id TEXT NOT NULL DEFAULT '',
            order_role TEXT NOT NULL DEFAULT '',
            state TEXT NOT NULL CHECK (length(trim(state)) > 0),
            reconciliation_version INTEGER NOT NULL CHECK (reconciliation_version >= 1),
            needs_reconciliation INTEGER NOT NULL DEFAULT 0 CHECK (needs_reconciliation IN (0, 1)),
            checkpoint_json TEXT NOT NULL,
            inconsistency_reasons_json TEXT NOT NULL DEFAULT '[]',
            created_at_ms INTEGER NULL,
            updated_at_ms INTEGER NULL,
            terminal_at_ms INTEGER NULL,
            CHECK (length(trim(ord_id)) > 0 OR length(trim(cl_ord_id)) > 0)
        );
        """
    )

    # Migration idempotente non destructive pour les bases créées avant B2.4.3
    existing_cols = {
        str(row[1]).strip().lower()
        for row in conn.execute("PRAGMA table_info(exchange_orders_lifecycle);").fetchall()
    }
    for col_name in (
        "slot_id",
        "client_trade_uid",
        "algo_id",
        "attach_algo_cl_ord_id",
        "order_role",
    ):
        if col_name not in existing_cols:
            conn.execute(
                f"ALTER TABLE exchange_orders_lifecycle ADD COLUMN {col_name} TEXT NOT NULL DEFAULT '';"
            )

    conn.executescript(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_eol_unique_ord_id
            ON exchange_orders_lifecycle (exchange, trading_mode, inst_id, ord_id)
            WHERE ord_id <> '';

        CREATE UNIQUE INDEX IF NOT EXISTS idx_eol_unique_cl_ord_id
            ON exchange_orders_lifecycle (exchange, trading_mode, inst_id, cl_ord_id)
            WHERE cl_ord_id <> '';

        CREATE UNIQUE INDEX IF NOT EXISTS idx_eol_unique_algo_id
            ON exchange_orders_lifecycle (exchange, trading_mode, inst_id, algo_id)
            WHERE algo_id <> '';

        CREATE UNIQUE INDEX IF NOT EXISTS idx_eol_unique_attach_algo_cl_ord_id
            ON exchange_orders_lifecycle (exchange, trading_mode, inst_id, attach_algo_cl_ord_id)
            WHERE attach_algo_cl_ord_id <> '';

        CREATE UNIQUE INDEX IF NOT EXISTS idx_eol_unique_entry_per_trade
            ON exchange_orders_lifecycle (exchange, trading_mode, client_trade_uid)
            WHERE client_trade_uid <> '' AND order_role = 'entry';

        CREATE INDEX IF NOT EXISTS idx_eol_mode_state
            ON exchange_orders_lifecycle (exchange, trading_mode, state, updated_at_ms);

        CREATE INDEX IF NOT EXISTS idx_eol_slot_state
            ON exchange_orders_lifecycle (exchange, trading_mode, slot_id, state);

        CREATE INDEX IF NOT EXISTS idx_eol_client_trade_uid
            ON exchange_orders_lifecycle (exchange, trading_mode, client_trade_uid);

        CREATE TABLE IF NOT EXISTS exchange_order_transitions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            internal_uid TEXT NOT NULL CHECK (length(trim(internal_uid)) > 0),
            seq INTEGER NOT NULL CHECK (seq >= 1),
            from_state TEXT NULL,
            to_state TEXT NOT NULL CHECK (length(trim(to_state)) > 0),
            trigger TEXT NOT NULL CHECK (length(trim(trigger)) > 0),
            reason TEXT NOT NULL DEFAULT '',
            executed_contracts TEXT NOT NULL,
            reconciliation_version INTEGER NOT NULL CHECK (reconciliation_version >= 1),
            event_ts_ms INTEGER NULL,
            UNIQUE (internal_uid, seq)
        );

        CREATE INDEX IF NOT EXISTS idx_eot_uid_seq
            ON exchange_order_transitions (internal_uid, seq ASC);

        CREATE TABLE IF NOT EXISTS exchange_processed_fills (
            exchange TEXT NOT NULL CHECK (length(trim(exchange)) > 0),
            trading_mode TEXT NOT NULL CHECK (trading_mode IN ('demo', 'live')),
            fill_uid TEXT NOT NULL CHECK (length(trim(fill_uid)) > 0),
            internal_uid TEXT NOT NULL CHECK (length(trim(internal_uid)) > 0),
            inst_id TEXT NOT NULL CHECK (length(trim(inst_id)) > 0),
            ord_id TEXT NOT NULL CHECK (length(trim(ord_id)) > 0),
            bill_id TEXT NOT NULL DEFAULT '',
            trade_id TEXT NOT NULL DEFAULT '',
            fill_json TEXT NOT NULL,
            processed_at_ms INTEGER NOT NULL,
            PRIMARY KEY (exchange, trading_mode, fill_uid)
        );

        CREATE UNIQUE INDEX IF NOT EXISTS idx_epf_unique_bill_id
            ON exchange_processed_fills (exchange, trading_mode, inst_id, bill_id)
            WHERE bill_id <> '';

        CREATE UNIQUE INDEX IF NOT EXISTS idx_epf_unique_ord_trade_id
            ON exchange_processed_fills (exchange, trading_mode, inst_id, ord_id, trade_id)
            WHERE trade_id <> '';

        CREATE INDEX IF NOT EXISTS idx_epf_internal_uid
            ON exchange_processed_fills (internal_uid, processed_at_ms ASC);
        """
    )


class ExchangeOutboxRepository:
    """Repository SQLite WAL durable pour l'Outbox DEMO/LIVE."""

    def __init__(
        self,
        *,
        sqlite_path: str = DEFAULT_EXCHANGE_OUTBOX_DB_PATH,
        busy_timeout_ms: int = 5000,
    ) -> None:
        self._sqlite_path = sqlite_path
        self._busy_timeout_ms = max(500, int(busy_timeout_ms))
        self._conn: sqlite3.Connection | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._db_lock = asyncio.Lock()

    @property
    def sqlite_path(self) -> str:
        return self._sqlite_path

    @property
    def is_open(self) -> bool:
        return self._conn is not None

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("ExchangeOutboxRepository non initialisé.")
        return self._conn

    async def _run_db(self, fn: Callable[..., _T], *args: Any) -> _T:
        if self._executor is None:
            raise RuntimeError("ExchangeOutboxRepository executor non initialisé.")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    @staticmethod
    def _create_schema(conn: sqlite3.Connection) -> None:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS exchange_sync_outbox (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                client_trade_uid TEXT NOT NULL,
                trading_mode TEXT NOT NULL CHECK (trading_mode IN ('demo', 'live')),
                event_type TEXT NOT NULL CHECK (event_type IN ('CREATE', 'UPDATE', 'CLOSE', 'JOURNAL_UPSERT')),
                version INTEGER NOT NULL,
                payload_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                retry_count INTEGER NOT NULL DEFAULT 0,
                next_retry_at TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'SYNCED', 'FAILED')),
                last_error TEXT NULL,
                synced_at TEXT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_outbox_status_retry
                ON exchange_sync_outbox (status, next_retry_at, id);
            CREATE INDEX IF NOT EXISTS idx_outbox_uid_version
                ON exchange_sync_outbox (client_trade_uid, version, id);

            CREATE TABLE IF NOT EXISTS exchange_trade_id_map (
                client_trade_uid TEXT PRIMARY KEY,
                supabase_trade_id TEXT NULL,
                last_version INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL
            );
            """
        )
        ensure_exchange_lifecycle_schema(conn)
        conn.commit()

    def _init_sync(self) -> None:
        if self._conn is not None:
            return
        if self._sqlite_path != ":memory:":
            Path(self._sqlite_path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self._sqlite_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute(f"PRAGMA busy_timeout={self._busy_timeout_ms};")
        self._create_schema(conn)
        self._conn = conn

    async def initialize(self) -> None:
        if self._conn is not None:
            return
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="exchange-outbox")
        async with self._db_lock:
            await self._run_db(self._init_sync)

    def _close_sync(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    async def close(self) -> None:
        async with self._db_lock:
            await self._run_db(self._close_sync)
        if self._executor is not None:
            self._executor.shutdown(wait=True)
            self._executor = None

    def _enqueue_sync(
        self,
        *,
        client_trade_uid: str,
        trading_mode: str,
        event_type: str,
        payload: dict[str, Any],
        supabase_trade_id: str | None,
    ) -> str:
        conn = self._require_conn()
        now_iso = _utc_iso()
        event_id = str(uuid4())
        try:
            conn.execute("BEGIN")
            row = conn.execute(
                "SELECT supabase_trade_id, last_version FROM exchange_trade_id_map WHERE client_trade_uid = ?",
                (client_trade_uid,),
            ).fetchone()
            next_version = (int(row["last_version"]) + 1) if row is not None else 1
            known_sb_id = supabase_trade_id or (str(row["supabase_trade_id"]) if (row is not None and row["supabase_trade_id"]) else None)

            if row is None:
                conn.execute(
                    """
                    INSERT INTO exchange_trade_id_map (client_trade_uid, supabase_trade_id, last_version, updated_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (client_trade_uid, known_sb_id, next_version, now_iso),
                )
            else:
                conn.execute(
                    """
                    UPDATE exchange_trade_id_map
                    SET supabase_trade_id = COALESCE(?, supabase_trade_id),
                        last_version = ?,
                        updated_at = ?
                    WHERE client_trade_uid = ?
                    """,
                    (known_sb_id, next_version, now_iso, client_trade_uid),
                )

            conn.execute(
                """
                INSERT INTO exchange_sync_outbox (
                    event_id, client_trade_uid, trading_mode, event_type, version,
                    payload_json, created_at, retry_count, next_retry_at, status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, 'PENDING')
                """,
                (
                    event_id,
                    client_trade_uid,
                    trading_mode,
                    event_type,
                    next_version,
                    json.dumps(payload, default=str),
                    now_iso,
                    now_iso,
                ),
            )
            conn.commit()
            return event_id
        except Exception:
            conn.rollback()
            raise

    async def enqueue_event(
        self,
        *,
        client_trade_uid: str,
        trading_mode: str,
        event_type: str,
        payload: dict[str, Any],
        supabase_trade_id: str | None = None,
    ) -> str:
        if trading_mode not in ("demo", "live"):
            raise ValueError(f"Outbox réservée à DEMO/LIVE (reçu: {trading_mode})")
        async with self._db_lock:
            return await self._run_db(
                lambda: self._enqueue_sync(
                    client_trade_uid=client_trade_uid,
                    trading_mode=trading_mode,
                    event_type=event_type,
                    payload=payload,
                    supabase_trade_id=supabase_trade_id,
                )
            )

    def _mark_synced_sync(self, event_id: str, client_trade_uid: str, supabase_trade_id: str | None) -> None:
        conn = self._require_conn()
        now_iso = _utc_iso()
        try:
            conn.execute("BEGIN")
            conn.execute(
                """
                UPDATE exchange_sync_outbox
                SET status = 'SYNCED', synced_at = ?, last_error = NULL
                WHERE event_id = ?
                """,
                (now_iso, event_id),
            )
            if supabase_trade_id:
                conn.execute(
                    """
                    UPDATE exchange_trade_id_map
                    SET supabase_trade_id = ?, updated_at = ?
                    WHERE client_trade_uid = ?
                    """,
                    (supabase_trade_id, now_iso, client_trade_uid),
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    async def mark_synced(
        self,
        *,
        event_id: str,
        client_trade_uid: str,
        supabase_trade_id: str | None = None,
    ) -> None:
        async with self._db_lock:
            await self._run_db(self._mark_synced_sync, event_id, client_trade_uid, supabase_trade_id)

    def _mark_retry_sync(self, event_id: str, error: str, backoff_sec: float) -> None:
        conn = self._require_conn()
        next_dt = _utc_now() + timedelta(seconds=max(0.0, float(backoff_sec)))
        try:
            conn.execute("BEGIN")
            conn.execute(
                """
                UPDATE exchange_sync_outbox
                SET retry_count = retry_count + 1,
                    next_retry_at = ?,
                    last_error = ?
                WHERE event_id = ?
                """,
                (_utc_iso(next_dt), str(error)[:500], event_id),
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    async def mark_retry(self, *, event_id: str, error: str, backoff_sec: float) -> None:
        async with self._db_lock:
            await self._run_db(self._mark_retry_sync, event_id, error, backoff_sec)

    def _get_due_events_sync(self, limit: int) -> list[OutboxEvent]:
        conn = self._require_conn()
        now_iso = _utc_iso()
        # Un seul événement PENDING le plus ancien par client_trade_uid (ordre strict par trade,
        # sans bloquer les autres trades si l'un échoue).
        rows = conn.execute(
            """
            SELECT o.*
            FROM exchange_sync_outbox o
            INNER JOIN (
                SELECT client_trade_uid, MIN(version) AS min_ver
                FROM exchange_sync_outbox
                WHERE status = 'PENDING'
                GROUP BY client_trade_uid
            ) head
              ON o.client_trade_uid = head.client_trade_uid
             AND o.version = head.min_ver
            WHERE o.status = 'PENDING'
              AND o.next_retry_at <= ?
            ORDER BY o.id ASC
            LIMIT ?
            """,
            (now_iso, int(limit)),
        ).fetchall()
        out: list[OutboxEvent] = []
        for r in rows:
            out.append(
                OutboxEvent(
                    id=int(r["id"]),
                    event_id=str(r["event_id"]),
                    client_trade_uid=str(r["client_trade_uid"]),
                    trading_mode=str(r["trading_mode"]),
                    event_type=str(r["event_type"]),
                    version=int(r["version"]),
                    payload=json.loads(r["payload_json"]),
                    created_at=str(r["created_at"]),
                    retry_count=int(r["retry_count"]),
                    next_retry_at=str(r["next_retry_at"]),
                    status=str(r["status"]),
                    last_error=r["last_error"],
                )
            )
        return out

    async def get_due_events(self, *, limit: int = 50) -> list[OutboxEvent]:
        async with self._db_lock:
            return await self._run_db(self._get_due_events_sync, limit)

    def _get_mapped_trade_id_sync(self, client_trade_uid: str) -> str | None:
        conn = self._require_conn()
        row = conn.execute(
            "SELECT supabase_trade_id FROM exchange_trade_id_map WHERE client_trade_uid = ?",
            (client_trade_uid,),
        ).fetchone()
        if row and row["supabase_trade_id"]:
            return str(row["supabase_trade_id"])
        return None

    async def get_mapped_trade_id(self, client_trade_uid: str) -> str | None:
        async with self._db_lock:
            return await self._run_db(self._get_mapped_trade_id_sync, client_trade_uid)

    def _get_metrics_sync(self) -> dict[str, Any]:
        conn = self._require_conn()
        counts = {
            row["status"]: int(row["cnt"])
            for row in conn.execute(
                "SELECT status, COUNT(*) AS cnt FROM exchange_sync_outbox GROUP BY status"
            ).fetchall()
        }
        oldest = conn.execute(
            "SELECT MIN(created_at) AS oldest FROM exchange_sync_outbox WHERE status = 'PENDING'"
        ).fetchone()
        oldest_age: float | None = None
        if oldest and oldest["oldest"]:
            dt = datetime.fromisoformat(str(oldest["oldest"]))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            oldest_age = max(0.0, (_utc_now() - dt).total_seconds())
        return {
            "pending_count": counts.get("PENDING", 0),
            "synced_count": counts.get("SYNCED", 0),
            "failed_count": counts.get("FAILED", 0),
            "oldest_pending_age_sec": oldest_age,
        }

    async def get_metrics(self) -> dict[str, Any]:
        async with self._db_lock:
            return await self._run_db(self._get_metrics_sync)


class ExchangeSyncWorker:
    """
    Worker asynchrone indépendant de reprise Outbox DEMO/LIVE et de rattrapage
    des trades CLOSED manquants dans `trade_journal`.
    """

    def __init__(
        self,
        *,
        outbox: ExchangeOutboxRepository,
        trade_repository: Any,
        poll_interval_sec: float = 5.0,
        initial_backoff_sec: float = 2.0,
        max_backoff_sec: float = 60.0,
        request_timeout_sec: float = 10.0,
        catchup_interval_sec: float = 300.0,
        supabase_client: Any | None = None,
    ) -> None:
        self._outbox = outbox
        self._trade_repo = trade_repository
        self._poll_interval_sec = max(0.05, float(poll_interval_sec))
        self._initial_backoff_sec = max(0.1, float(initial_backoff_sec))
        self._max_backoff_sec = max(self._initial_backoff_sec, float(max_backoff_sec))
        self._request_timeout_sec = max(1.0, float(request_timeout_sec))
        self._catchup_interval_sec = max(1.0, float(catchup_interval_sec))
        self._supabase_client = supabase_client

        self._running = False
        self._task: asyncio.Task[None] | None = None
        self._last_catchup_ts: float = 0.0

        # Métriques observables
        self.events_succeeded: int = 0
        self.events_failed: int = 0
        self.catchup_synced: int = 0
        self.consecutive_failures: int = 0

    def _client(self) -> Any:
        return self._supabase_client if self._supabase_client is not None else SUPABASE.client

    async def start(self) -> None:
        if self._running:
            return
        if self._supabase_client is None and not SUPABASE.is_connected:
            logger.info("[ExchangeSyncWorker] Supabase non connecté : démarrage ignoré.")
            return
        await self._outbox.initialize()
        self._running = True
        self._task = asyncio.create_task(self._run_loop(), name="ExchangeSyncWorker")
        logger.info("[ExchangeSyncWorker] Démarré.")

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        await self._outbox.close()
        logger.info("[ExchangeSyncWorker] Arrêté proprement.")

    async def _run_loop(self) -> None:
        loop = asyncio.get_running_loop()
        while self._running:
            try:
                await self.process_pending_once()
                now_m = loop.time()
                if now_m - self._last_catchup_ts >= self._catchup_interval_sec:
                    await self.catchup_missing_journal_entries()
                    self._last_catchup_ts = now_m
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("[ExchangeSyncWorker] Erreur boucle principale : %s", exc)
            await asyncio.sleep(self._poll_interval_sec)

    async def process_pending_once(self, *, limit: int = 50) -> int:
        events = await self._outbox.get_due_events(limit=limit)
        processed = 0
        for ev in events:
            try:
                sb_id = await asyncio.wait_for(
                    self._dispatch_event(ev),
                    timeout=self._request_timeout_sec,
                )
                await self._outbox.mark_synced(
                    event_id=ev.event_id,
                    client_trade_uid=ev.client_trade_uid,
                    supabase_trade_id=sb_id,
                )
                self.events_succeeded += 1
                self.consecutive_failures = 0
                processed += 1
            except Exception as exc:
                self.events_failed += 1
                self.consecutive_failures += 1
                backoff = min(self._max_backoff_sec, self._initial_backoff_sec * (2 ** min(ev.retry_count, 6)))
                await self._outbox.mark_retry(
                    event_id=ev.event_id,
                    error=str(exc),
                    backoff_sec=backoff,
                )
                logger.warning(
                    "[ExchangeSyncWorker] Échec event=%s (%s, uid=%s, retry=%d) : %s",
                    ev.event_id,
                    ev.event_type,
                    ev.client_trade_uid,
                    ev.retry_count + 1,
                    exc,
                )
        return processed

    async def _resolve_supabase_trade_id(self, ev: OutboxEvent) -> str | None:
        mapped = await self._outbox.get_mapped_trade_id(ev.client_trade_uid)
        if mapped:
            return mapped
        payload_id = ev.payload.get("trade_record", {}).get("id") or ev.payload.get("source_trade_id")
        if payload_id:
            return str(payload_id)
        client = self._client()
        q = (
            client.table("trades")
            .select("id")
            .eq("trading_mode", ev.trading_mode)
            .eq("client_trade_uid", ev.client_trade_uid)
            .limit(1)
        )
        res = await asyncio.to_thread(q.execute)
        rows = (res.data or []) if res else []
        if rows and rows[0].get("id"):
            return str(rows[0]["id"])
        return None

    async def _insert_trades_with_fallback(self, client: Any, record: dict[str, Any]) -> Any:
        from storage.trades import TradeRepository

        rec = dict(record)
        rec.pop("id", None)
        try:
            return await asyncio.to_thread(client.table("trades").insert(rec).execute)
        except Exception as exc:
            if TradeRepository.is_missing_column_error(exc):
                fb = TradeRepository.strip_optional_e5a_columns(rec)
                return await asyncio.to_thread(client.table("trades").insert(fb).execute)
            raise

    async def _update_trades_with_fallback(self, client: Any, sb_id: str, record: dict[str, Any]) -> Any:
        from storage.trades import TradeRepository

        rec = dict(record)
        rec.pop("id", None)
        try:
            return await asyncio.to_thread(
                client.table("trades").update(rec).eq("id", sb_id).execute
            )
        except Exception as exc:
            if TradeRepository.is_missing_column_error(exc):
                fb = TradeRepository.strip_optional_e5a_columns(rec)
                return await asyncio.to_thread(
                    client.table("trades").update(fb).eq("id", sb_id).execute
                )
            raise

    async def _dispatch_event(self, ev: OutboxEvent) -> str | None:
        client = self._client()
        trade_rec = dict(ev.payload.get("trade_record") or {})
        journal_rec = dict(ev.payload.get("journal_record") or {})

        if ev.event_type == "CREATE":
            existing_id = await self._resolve_supabase_trade_id(ev)
            if existing_id:
                return existing_id
            res = await self._insert_trades_with_fallback(client, trade_rec)
            rows = (res.data or []) if res else []
            if not rows or not rows[0].get("id"):
                raise RuntimeError("Création trades sans identifiant retourné.")
            return str(rows[0]["id"])

        if ev.event_type in ("UPDATE", "CLOSE"):
            sb_id = await self._resolve_supabase_trade_id(ev)
            if not sb_id:
                # Le CREATE initial avait échoué : créer d'abord de façon idempotente
                ins_res = await self._insert_trades_with_fallback(client, trade_rec)
                ins_rows = (ins_res.data or []) if ins_res else []
                if not ins_rows or not ins_rows[0].get("id"):
                    raise RuntimeError("Impossible de réconcilier l'identifiant dans trades.")
                sb_id = str(ins_rows[0]["id"])
            else:
                await self._update_trades_with_fallback(client, sb_id, trade_rec)

            if ev.event_type == "CLOSE" and journal_rec:
                journal_rec["source_trade_id"] = sb_id
                await asyncio.to_thread(
                    client.rpc("upsert_trade_journal_safe", {"payload": journal_rec}).execute
                )
            return sb_id

        if ev.event_type == "JOURNAL_UPSERT":
            sb_id = await self._resolve_supabase_trade_id(ev)
            if not sb_id:
                raise RuntimeError(f"source_trade_id introuvable pour uid={ev.client_trade_uid}")
            journal_rec["source_trade_id"] = sb_id
            await asyncio.to_thread(
                client.rpc("upsert_trade_journal_safe", {"payload": journal_rec}).execute
            )
            return sb_id

        raise ValueError(f"Type d'événement inconnu : {ev.event_type}")

    async def catchup_missing_journal_entries(self, *, page_size: int = 100) -> int:
        """
        Rattrape les trades CLOSED présents dans `trades` (DEMO/LIVE)
        qui ne figurent pas encore dans `trade_journal`.
        """
        client = self._client()
        synced = 0
        for env in ("demo", "live"):
            offset = 0
            while True:
                q = (
                    client.table("trades")
                    .select("*")
                    .eq("trading_mode", env)
                    .eq("status", "CLOSED")
                    .order("closed_at", desc=True)
                    .order("id", desc=True)
                    .range(offset, offset + page_size - 1)
                )
                res = await asyncio.wait_for(asyncio.to_thread(q.execute), timeout=self._request_timeout_sec)
                rows = (res.data or []) if res else []
                if not rows:
                    break

                ids = [str(r["id"]) for r in rows if r.get("id")]
                if ids:
                    jq = (
                        client.table("trade_journal")
                        .select("source_trade_id")
                        .eq("trading_mode", env)
                        .in_("source_trade_id", ids)
                    )
                    jres = await asyncio.wait_for(asyncio.to_thread(jq.execute), timeout=self._request_timeout_sec)
                    present = {str(r["source_trade_id"]) for r in ((jres.data or []) if jres else []) if r.get("source_trade_id")}
                else:
                    present = set()

                for row in rows:
                    tid = str(row.get("id") or "")
                    if not tid or tid in present:
                        continue
                    try:
                        trade_obj = self._trade_repo._from_record(row)
                        j_payload = self._trade_repo._to_journal_record(trade_obj)
                        await asyncio.wait_for(
                            asyncio.to_thread(
                                client.rpc("upsert_trade_journal_safe", {"payload": j_payload}).execute
                            ),
                            timeout=self._request_timeout_sec,
                        )
                        synced += 1
                        self.catchup_synced += 1
                    except Exception as exc:
                        logger.warning("[ExchangeSyncWorker] Rattrapage échoué pour trade id=%s : %s", tid, exc)

                if len(rows) < page_size:
                    break
                offset += page_size
        return synced
