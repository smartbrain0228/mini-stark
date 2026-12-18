"""
storage/advanced_market.py

Repository hybride (Lot D1.5) pour la persistance des données avancées OKX :
- Stockage local SQLite en mode WAL (écrivain unique asynchrone, transactions atomiques).
- Synchronisation asynchrone par batch vers Supabase (upsert idempotent).
- Rétention locale (ne supprime JAMAIS les événements non synchronisés `synced = 0`).
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable, TypeVar

_T = TypeVar("_T")

logger = logging.getLogger(__name__)


def build_liquidation_fingerprint(
    *,
    market_type: str,
    symbol: str,
    side: str,
    pos_side: str | None,
    bankruptcy_price: float,
    size: float,
    exchange_ts_ms: int,
    instrument_id: str = "",
    bankruptcy_loss: float | None = None,
) -> str:
    """
    Calcule un fingerprint SHA-256 déterministe à partir des champs réels OKX d'une liquidation.
    Inclut `instrument_id` et `bankruptcy_loss` lorsqu'ils sont présents.

    Limite connue : le flux public OKX `liquidation-orders` ne fournit aucun identifiant unique
    (`tradeId` / `ordId`). Deux liquidations distinctes ayant 100 % de champs identiques dans la
    même milliseconde produiront donc le même fingerprint afin de préserver l'idempotence en cas
    de replay de transport.
    """
    inst_norm = (instrument_id or "").strip().upper()
    loss_norm = f"{float(bankruptcy_loss)}" if bankruptcy_loss is not None else ""
    raw = (
        f"{market_type.strip().upper()}|{symbol.strip().upper()}|{inst_norm}|"
        f"{side.strip().lower()}|{(pos_side or '').strip().lower()}|"
        f"{float(bankruptcy_price)}|{float(size)}|{loss_norm}|{int(exchange_ts_ms)}"
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class AdvancedMarketRepository:
    """
    Gère la persistance SQLite WAL locale et la synchronisation par batch vers Supabase
    pour `advanced_open_interest`, `advanced_funding_rates` et `advanced_liquidations`.
    """

    def __init__(
        self,
        *,
        sqlite_path: str = "data/advanced_market.db",
        supabase_client: Any | None = None,
        supabase_timeout_sec: float = 10.0,
    ) -> None:
        self._sqlite_path = sqlite_path
        self._supabase_client = supabase_client
        self._supabase_timeout_sec = float(supabase_timeout_sec)
        self._conn: sqlite3.Connection | None = None
        self._db_lock = asyncio.Lock()
        self._executor: ThreadPoolExecutor | None = None

    @property
    def is_open(self) -> bool:
        return self._conn is not None

    @property
    def has_supabase_client(self) -> bool:
        return self._supabase_client is not None

    def set_supabase_client(self, client: Any | None) -> None:
        self._supabase_client = client

    async def _run_db(self, fn: Callable[..., _T], *args: Any) -> _T:
        """Exécute une fonction SQLite synchrone sur le thread dédié hors boucle asyncio."""
        if self._executor is None:
            raise RuntimeError("AdvancedMarketRepository executor non initialisé.")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    def _initialize_sync(self) -> None:
        if self._conn is not None:
            return
        if self._sqlite_path != ":memory:":
            Path(self._sqlite_path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self._sqlite_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        mode_row = conn.execute("PRAGMA journal_mode=WAL;").fetchone()
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        self._create_schema(conn)
        self._conn = conn
        mode = str(mode_row[0]).lower() if mode_row else "unknown"
        logger.info("AdvancedMarketRepository SQLite initialisé (mode=%s, path=%s).", mode, self._sqlite_path)

    async def initialize(self) -> None:
        """Ouvre la base SQLite en mode WAL et crée les tables/index si absents."""
        async with self._db_lock:
            if self._conn is not None:
                return
            if self._executor is None:
                self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="adv-sqlite")
            await self._run_db(self._initialize_sync)

    def _close_sync(self) -> None:
        if self._conn is not None:
            try:
                self._conn.commit()
                self._conn.close()
            finally:
                self._conn = None

    async def close(self) -> None:
        """Ferme proprement la connexion SQLite et son thread dédié."""
        async with self._db_lock:
            if self._executor is not None:
                try:
                    await self._run_db(self._close_sync)
                finally:
                    self._executor.shutdown(wait=True)
                    self._executor = None
                logger.info("AdvancedMarketRepository SQLite fermé proprement.")
            elif self._conn is not None:
                self._close_sync()
                logger.info("AdvancedMarketRepository SQLite fermé proprement.")

    @staticmethod
    def _create_schema(conn: sqlite3.Connection) -> None:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS advanced_open_interest (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                market_type TEXT NOT NULL,
                symbol TEXT NOT NULL,
                instrument_id TEXT NOT NULL DEFAULT '',
                oi_contracts REAL NOT NULL,
                oi_ccy REAL NOT NULL,
                oi_usd REAL NULL,
                exchange_ts_ms INTEGER NOT NULL,
                received_ts_ms INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                synced INTEGER NOT NULL DEFAULT 0,
                synced_at_ms INTEGER NULL,
                UNIQUE (market_type, symbol, exchange_ts_ms)
            );
            CREATE INDEX IF NOT EXISTS idx_adv_oi_symbol_ts
                ON advanced_open_interest (symbol, exchange_ts_ms DESC);
            CREATE INDEX IF NOT EXISTS idx_adv_oi_unsynced
                ON advanced_open_interest (synced, id ASC);

            CREATE TABLE IF NOT EXISTS advanced_funding_rates (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                market_type TEXT NOT NULL,
                symbol TEXT NOT NULL,
                instrument_id TEXT NOT NULL DEFAULT '',
                funding_rate REAL NOT NULL,
                next_funding_rate REAL NULL,
                funding_time_ms INTEGER NOT NULL,
                next_funding_time_ms INTEGER NULL,
                min_funding_rate REAL NULL,
                max_funding_rate REAL NULL,
                interest_rate REAL NULL,
                method TEXT NULL,
                exchange_ts_ms INTEGER NOT NULL,
                received_ts_ms INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                synced INTEGER NOT NULL DEFAULT 0,
                synced_at_ms INTEGER NULL,
                UNIQUE (market_type, symbol, exchange_ts_ms, funding_time_ms)
            );
            CREATE INDEX IF NOT EXISTS idx_adv_fr_symbol_ft
                ON advanced_funding_rates (symbol, funding_time_ms DESC);
            CREATE INDEX IF NOT EXISTS idx_adv_fr_unsynced
                ON advanced_funding_rates (synced, id ASC);

            CREATE TABLE IF NOT EXISTS advanced_liquidations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                market_type TEXT NOT NULL,
                symbol TEXT NOT NULL,
                instrument_id TEXT NOT NULL DEFAULT '',
                side TEXT NOT NULL,
                pos_side TEXT NULL,
                bankruptcy_price REAL NOT NULL,
                size REAL NOT NULL,
                bankruptcy_loss REAL NULL,
                exchange_ts_ms INTEGER NOT NULL,
                received_ts_ms INTEGER NOT NULL,
                event_fingerprint TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                synced INTEGER NOT NULL DEFAULT 0,
                synced_at_ms INTEGER NULL,
                UNIQUE (event_fingerprint)
            );
            CREATE INDEX IF NOT EXISTS idx_adv_liq_symbol_ts
                ON advanced_liquidations (symbol, exchange_ts_ms DESC);
            CREATE INDEX IF NOT EXISTS idx_adv_liq_unsynced
                ON advanced_liquidations (synced, id ASC);
            """
        )
        conn.commit()

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("AdvancedMarketRepository n'est pas initialisé.")
        return self._conn

    # ==========================================================
    # Écriture atomique par batch dans SQLite (INSERT OR IGNORE)
    # ==========================================================

    def _insert_batch_sync(
        self,
        oi_list: list[dict[str, Any]],
        fr_list: list[dict[str, Any]],
        liq_list: list[dict[str, Any]],
    ) -> dict[str, int]:
        now_ms = int(time.time() * 1000)
        conn = self._require_conn()
        inserted = {"open_interest": 0, "funding_rates": 0, "liquidations": 0}
        try:
            conn.execute("BEGIN")
            for row in oi_list:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO advanced_open_interest (
                        market_type, symbol, instrument_id, oi_contracts, oi_ccy, oi_usd,
                        exchange_ts_ms, received_ts_ms, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        str(row["market_type"]).upper(),
                        str(row["symbol"]).upper(),
                        str(row.get("instrument_id") or ""),
                        float(row["oi_contracts"]),
                        float(row["oi_ccy"]),
                        float(row["oi_usd"]) if row.get("oi_usd") is not None else None,
                        int(row["exchange_ts_ms"]),
                        int(row["received_ts_ms"]),
                        now_ms,
                    ),
                )
                inserted["open_interest"] += cur.rowcount

            for row in fr_list:
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO advanced_funding_rates (
                        market_type, symbol, instrument_id, funding_rate, next_funding_rate,
                        funding_time_ms, next_funding_time_ms, min_funding_rate, max_funding_rate,
                        interest_rate, method, exchange_ts_ms, received_ts_ms, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        str(row["market_type"]).upper(),
                        str(row["symbol"]).upper(),
                        str(row.get("instrument_id") or ""),
                        float(row["funding_rate"]),
                        float(row["next_funding_rate"]) if row.get("next_funding_rate") is not None else None,
                        int(row["funding_time_ms"]),
                        int(row["next_funding_time_ms"]) if row.get("next_funding_time_ms") is not None else None,
                        float(row["min_funding_rate"]) if row.get("min_funding_rate") is not None else None,
                        float(row["max_funding_rate"]) if row.get("max_funding_rate") is not None else None,
                        float(row["interest_rate"]) if row.get("interest_rate") is not None else None,
                        str(row["method"]) if row.get("method") else None,
                        int(row["exchange_ts_ms"]),
                        int(row["received_ts_ms"]),
                        now_ms,
                    ),
                )
                inserted["funding_rates"] += cur.rowcount

            for row in liq_list:
                mt = str(row["market_type"]).upper()
                sym = str(row["symbol"]).upper()
                side = str(row["side"]).lower()
                pos_side = str(row["pos_side"]).lower() if row.get("pos_side") else None
                bk_px = float(row["bankruptcy_price"])
                sz = float(row["size"])
                ex_ts = int(row["exchange_ts_ms"])
                inst_id = str(row.get("instrument_id") or "")
                bk_loss = float(row["bankruptcy_loss"]) if row.get("bankruptcy_loss") is not None else None
                fp = row.get("event_fingerprint") or build_liquidation_fingerprint(
                    market_type=mt,
                    symbol=sym,
                    side=side,
                    pos_side=pos_side,
                    bankruptcy_price=bk_px,
                    size=sz,
                    exchange_ts_ms=ex_ts,
                    instrument_id=inst_id,
                    bankruptcy_loss=bk_loss,
                )
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO advanced_liquidations (
                        market_type, symbol, instrument_id, side, pos_side,
                        bankruptcy_price, size, bankruptcy_loss,
                        exchange_ts_ms, received_ts_ms, event_fingerprint, created_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        mt,
                        sym,
                        inst_id,
                        side,
                        pos_side,
                        bk_px,
                        sz,
                        bk_loss,
                        ex_ts,
                        int(row["received_ts_ms"]),
                        fp,
                        now_ms,
                    ),
                )
                inserted["liquidations"] += cur.rowcount

            conn.commit()
            return inserted
        except Exception:
            conn.rollback()
            raise

    async def insert_batch(
        self,
        *,
        open_interest: list[dict[str, Any]] | None = None,
        funding_rates: list[dict[str, Any]] | None = None,
        liquidations: list[dict[str, Any]] | None = None,
    ) -> dict[str, int]:
        """Insère un batch mixte dans une unique transaction atomique SQLite (hors boucle asyncio)."""
        oi_list = open_interest or []
        fr_list = funding_rates or []
        liq_list = liquidations or []
        if not oi_list and not fr_list and not liq_list:
            return {"open_interest": 0, "funding_rates": 0, "liquidations": 0}

        async with self._db_lock:
            return await self._run_db(self._insert_batch_sync, oi_list, fr_list, liq_list)

    # ==========================================================
    # Synchronisation SQLite -> Supabase (idempotente)
    # ==========================================================

    def _read_pending_sync(self, table_name: str, cols: tuple[str, ...], batch_size: int) -> list[sqlite3.Row]:
        conn = self._require_conn()
        return conn.execute(
            f"SELECT id, {', '.join(cols)} FROM {table_name} WHERE synced = 0 ORDER BY id ASC LIMIT ?",
            (int(batch_size),),
        ).fetchall()

    def _mark_synced_sync(self, table_name: str, row_ids: list[int], now_ms: int) -> None:
        conn = self._require_conn()
        placeholders = ", ".join("?" for _ in row_ids)
        try:
            conn.execute("BEGIN")
            conn.execute(
                f"UPDATE {table_name} SET synced = 1, synced_at_ms = ? WHERE id IN ({placeholders})",
                [now_ms, *row_ids],
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    async def sync_pending_to_supabase(self, *, batch_size: int = 100) -> dict[str, int]:
        """
        Lit les événements `synced = 0` depuis SQLite, réalise un upsert idempotent vers Supabase,
        et ne marque `synced = 1` qu'après confirmation réussie de Supabase.
        """
        if self._supabase_client is None:
            return {"open_interest": 0, "funding_rates": 0, "liquidations": 0}

        synced_counts = {"open_interest": 0, "funding_rates": 0, "liquidations": 0}
        specs = (
            (
                "advanced_open_interest",
                "market_type,symbol,exchange_ts_ms",
                (
                    "market_type", "symbol", "instrument_id", "oi_contracts", "oi_ccy",
                    "oi_usd", "exchange_ts_ms", "received_ts_ms",
                ),
                "open_interest",
            ),
            (
                "advanced_funding_rates",
                "market_type,symbol,exchange_ts_ms,funding_time_ms",
                (
                    "market_type", "symbol", "instrument_id", "funding_rate", "next_funding_rate",
                    "funding_time_ms", "next_funding_time_ms", "min_funding_rate", "max_funding_rate",
                    "interest_rate", "method", "exchange_ts_ms", "received_ts_ms",
                ),
                "funding_rates",
            ),
            (
                "advanced_liquidations",
                "event_fingerprint",
                (
                    "market_type", "symbol", "instrument_id", "side", "pos_side",
                    "bankruptcy_price", "size", "bankruptcy_loss", "exchange_ts_ms",
                    "received_ts_ms", "event_fingerprint",
                ),
                "liquidations",
            ),
        )

        for table_name, conflict_cols, cols, metric_key in specs:
            async with self._db_lock:
                rows = await self._run_db(self._read_pending_sync, table_name, cols, batch_size)

            if not rows:
                continue

            row_ids = [int(r["id"]) for r in rows]
            payload_rows = [{col: r[col] for col in cols} for r in rows]

            def _do_upsert(tbl: str = table_name, data: list[dict[str, Any]] = payload_rows, conflict: str = conflict_cols) -> Any:
                return (
                    self._supabase_client.table(tbl)
                    .upsert(data, on_conflict=conflict)
                    .execute()
                )

            await asyncio.wait_for(
                asyncio.to_thread(_do_upsert),
                timeout=self._supabase_timeout_sec,
            )

            now_ms = int(time.time() * 1000)
            async with self._db_lock:
                await self._run_db(self._mark_synced_sync, table_name, row_ids, now_ms)
            synced_counts[metric_key] = len(row_ids)

        return synced_counts

    def _purge_synced_sync(self, cutoff_ms: int) -> dict[str, int]:
        deleted = {"open_interest": 0, "funding_rates": 0, "liquidations": 0}
        mapping = (
            ("advanced_open_interest", "open_interest"),
            ("advanced_funding_rates", "funding_rates"),
            ("advanced_liquidations", "liquidations"),
        )
        conn = self._require_conn()
        try:
            conn.execute("BEGIN")
            for table_name, key in mapping:
                cur = conn.execute(
                    f"DELETE FROM {table_name} WHERE synced = 1 AND received_ts_ms < ?",
                    (cutoff_ms,),
                )
                deleted[key] = cur.rowcount
            conn.commit()
            return deleted
        except Exception:
            conn.rollback()
            raise

    async def purge_synced_older_than(self, *, retention_days: int = 7, now_ms: int | None = None) -> dict[str, int]:
        """Supprime uniquement les événements déjà synchronisés (`synced = 1`) dépassant la rétention."""
        cur_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
        cutoff_ms = cur_ms - (max(1, int(retention_days)) * 86_400_000)
        async with self._db_lock:
            return await self._run_db(self._purge_synced_sync, cutoff_ms)

    def _purge_local_expired_sync(self, cutoff_ms: int) -> dict[str, int]:
        deleted = {"open_interest": 0, "funding_rates": 0, "liquidations": 0}
        mapping = (
            ("advanced_open_interest", "open_interest"),
            ("advanced_funding_rates", "funding_rates"),
            ("advanced_liquidations", "liquidations"),
        )
        conn = self._require_conn()
        try:
            conn.execute("BEGIN")
            for table_name, key in mapping:
                cur = conn.execute(
                    f"DELETE FROM {table_name} WHERE received_ts_ms < ?",
                    (cutoff_ms,),
                )
                deleted[key] = cur.rowcount
            conn.commit()
            return deleted
        except Exception:
            conn.rollback()
            raise

    async def purge_local_expired(self, *, retention_days: int = 7, now_ms: int | None = None) -> dict[str, int]:
        """
        Applique la politique de rétention locale `ADVANCED_RETENTION_DAYS` :
        - Si Supabase est activé (`_supabase_client is not None`), ne supprime QUE les lignes `synced = 1`.
        - Si Supabase est désactivé (`_supabase_client is None`), purge les lignes locales expirées
          pour éviter une croissance illimitée du fichier SQLite.
        """
        if self._supabase_client is not None:
            return await self.purge_synced_older_than(retention_days=retention_days, now_ms=now_ms)
        cur_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
        cutoff_ms = cur_ms - (max(1, int(retention_days)) * 86_400_000)
        async with self._db_lock:
            return await self._run_db(self._purge_local_expired_sync, cutoff_ms)

    def _count_rows_sync(self) -> dict[str, dict[str, int]]:
        out: dict[str, dict[str, int]] = {}
        conn = self._require_conn()
        for table_name in ("advanced_open_interest", "advanced_funding_rates", "advanced_liquidations"):
            total = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
            unsynced = conn.execute(f"SELECT COUNT(*) FROM {table_name} WHERE synced = 0").fetchone()[0]
            out[table_name] = {"total": int(total), "unsynced": int(unsynced)}
        return out

    async def count_rows(self) -> dict[str, dict[str, int]]:
        """Retourne le nombre total et non synchronisé par table (observabilité & tests)."""
        async with self._db_lock:
            return await self._run_db(self._count_rows_sync)

    # ==========================================================
    # Requêtes de consultation historique (lecture seule)
    # ==========================================================

    def _query_sync(self, sql: str, params: tuple[Any, ...]) -> list[dict[str, Any]]:
        conn = self._require_conn()
        rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    async def query_open_interest(self, symbol: str, *, market_type: str = "FUTURES", limit: int = 100) -> list[dict[str, Any]]:
        async with self._db_lock:
            return await self._run_db(
                self._query_sync,
                """
                SELECT * FROM advanced_open_interest
                WHERE market_type = ? AND symbol = ?
                ORDER BY exchange_ts_ms DESC LIMIT ?
                """,
                (market_type.upper(), symbol.upper(), int(limit)),
            )

    async def query_funding_rates(self, symbol: str, *, market_type: str = "FUTURES", limit: int = 100) -> list[dict[str, Any]]:
        async with self._db_lock:
            return await self._run_db(
                self._query_sync,
                """
                SELECT * FROM advanced_funding_rates
                WHERE market_type = ? AND symbol = ?
                ORDER BY funding_time_ms DESC, exchange_ts_ms DESC LIMIT ?
                """,
                (market_type.upper(), symbol.upper(), int(limit)),
            )

    async def query_liquidations(self, symbol: str, *, market_type: str = "FUTURES", limit: int = 100) -> list[dict[str, Any]]:
        async with self._db_lock:
            return await self._run_db(
                self._query_sync,
                """
                SELECT * FROM advanced_liquidations
                WHERE market_type = ? AND symbol = ?
                ORDER BY exchange_ts_ms DESC LIMIT ?
                """,
                (market_type.upper(), symbol.upper(), int(limit)),
            )
