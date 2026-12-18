"""
market/okx_lifecycle_repository.py

Persistance SQLite WAL transactionnelle et couche de restauration déterministe après
redémarrage pour le cycle de vie des ordres et fills OKX SWAP (Lot STARK — OKX B2.2.4).

Principes fondamentaux :
1. Base unique `data/exchange_journal_outbox.db` (partagée avec `storage/exchange_outbox.py`) :
   aucune création de seconde base et interdiction structurelle d'accéder à `data/paper_trading.db`.
2. Transactions atomiques strictes (`BEGIN IMMEDIATE ... COMMIT` / `ROLLBACK`) :
   - Écriture conjointe et indivisible dans `exchange_processed_fills`,
     `exchange_orders_lifecycle` et `exchange_order_transitions`.
   - Lecture-modification-écriture sérialisée depuis l'état validé en base (zéro perte
     en cas d'écritures concurrentes).
   - Aucun fill ni changement d'état n'est considéré comme traité tant que `COMMIT`
     n'a pas abouti ; en cas d'erreur avant `COMMIT`, annulation intégrale (`ROLLBACK`).
3. Zéro `float` dans les données persistées :
   - Validation récursive avant `json.dumps` et `parse_float` bloquant lors de `json.loads`.
4. Restauration déterministe et non destructive :
   - Vérification croisée entre `exchange_orders_lifecycle`, `exchange_order_transitions`
     et `exchange_processed_fills`.
   - En cas de corruption ou d'anomalie (JSON corrompu, checkpoint absent, transition
     manquante, fill orphelin, collision d'identité), aucune donnée n'est supprimée ni
     inventée : l'élément est signalé avec `needs_reconciliation=True` et un diagnostic précis.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
import json
import logging
from pathlib import Path
import sqlite3
from typing import Any, Callable, Iterable, Mapping, TypeVar

from config.trading_mode import TradingEnvironment
from market.okx_instruments import OkxInvalidInstrumentError, OkxSwapInstrument
from market.okx_models import OkxFillData, OkxOrderData
from market.okx_order_lifecycle import (
    LifecycleUpdateResult,
    OkxLifecycleError,
    OkxLifecycleSecurityError,
    OkxOrderIdentityConflictError,
    OkxOrderIdentityError,
    OkxOrderLifecycleRegistry,
    OkxOrderStateMachine,
    OrderIdentity,
    OrderLifecycleSnapshot,
    OrderLifecycleState,
)
from market.okx_reconciliation import (
    NormalizedFillEvent,
    OkxOrderFillAggregator,
    ReconciliationStatus,
    build_fill_uid,
)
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

_T = TypeVar("_T")

logger = logging.getLogger(__name__)


# ==============================================================================
# Exceptions spécialisées B2.2.4
# ==============================================================================


class OkxLifecyclePersistenceError(OkxLifecycleError):
    """Erreur de persistance ou de restauration SQLite du cycle de vie OKX."""


class OkxPersistenceConflictError(OkxLifecyclePersistenceError):
    """Conflit d'unicité ou tentative d'associer un fill/identifiant à deux ordres distincts."""


class OkxFloatSerializationError(OkxLifecyclePersistenceError):
    """Détection d'un `float` interdit lors de la sérialisation ou désérialisation JSON."""


class OkxOrderNotFoundError(OkxLifecyclePersistenceError, KeyError):
    """Ordre introuvable dans la persistance SQLite."""


# ==============================================================================
# Utilitaires stricts JSON sans float & validation de chemin
# ==============================================================================


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _assert_no_float_recursive(value: Any, path: str = "$") -> None:
    if isinstance(value, float):
        raise OkxFloatSerializationError(
            f"Type 'float' interdit lors de la sérialisation SQLite à '{path}' : {value!r}"
        )
    if isinstance(value, Decimal):
        raise OkxFloatSerializationError(
            f"Decimal brut non converti en str à '{path}' ({value!r}) : convertir explicitement en str."
        )
    if isinstance(value, Mapping):
        for k, v in value.items():
            _assert_no_float_recursive(v, f"{path}.{k}")
    elif isinstance(value, (list, tuple)):
        for idx, item in enumerate(value):
            _assert_no_float_recursive(item, f"{path}[{idx}]")


def _dumps_no_float(payload: Any) -> str:
    """Sérialise un objet JSON après vérification récursive de l'absence totale de `float`."""
    _assert_no_float_recursive(payload)
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def _reject_float_token(token: str) -> Any:
    raise OkxFloatSerializationError(
        f"Nombre JSON flottant non quoté détecté dans les données persistées : {token!r}"
    )


def _loads_no_float(raw: str) -> Any:
    """Désérialise une chaîne JSON en levant `OkxFloatSerializationError` si un flottant JSON apparaît."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("Chaîne JSON vide.")
    return json.loads(raw, parse_float=_reject_float_token)


def _validate_db_path_not_paper(sqlite_path: str) -> str:
    if not isinstance(sqlite_path, str) or not sqlite_path.strip():
        raise OkxLifecyclePersistenceError("sqlite_path ne peut pas être vide.")
    cleaned = sqlite_path.strip()
    if cleaned != ":memory:":
        resolved_name = Path(cleaned).name.lower()
        if resolved_name == "paper_trading.db" or "paper_trading" in Path(cleaned).stem.lower():
            raise OkxLifecycleSecurityError(
                f"SÉCURITÉ ABORT : interdiction absolue d'ouvrir ou modifier '{cleaned}' "
                "depuis OkxLifecycleRepository."
            )
    return cleaned


def _validate_mode_and_exchange(
    trading_mode: str | TradingEnvironment,
    exchange: str,
) -> tuple[str, str]:
    ident = OrderIdentity(
        exchange=exchange,
        trading_mode=trading_mode.value if isinstance(trading_mode, TradingEnvironment) else trading_mode,
        inst_id="BTC-USDT-SWAP",
        cl_ord_id="_mode_check_",
    )
    return ident.trading_mode, ident.exchange


# ==============================================================================
# Modèles immuables d'audit et de rapport de restauration
# ==============================================================================


class RecoveryAnomalyType(str, Enum):
    """Catégories explicites d'anomalies de persistance détectées à la restauration."""

    CORRUPT_CHECKPOINT_JSON = "CORRUPT_CHECKPOINT_JSON"
    MISSING_CHECKPOINT = "MISSING_CHECKPOINT"
    MISSING_TRANSITION = "MISSING_TRANSITION"
    ORPHAN_FILL = "ORPHAN_FILL"
    MISSING_PERSISTED_FILL = "MISSING_PERSISTED_FILL"
    IDENTITY_COLLISION = "IDENTITY_COLLISION"
    PARTIAL_DB_INCONSISTENCY = "PARTIAL_DB_INCONSISTENCY"
    MISSING_INSTRUMENT = "MISSING_INSTRUMENT"


@dataclass(frozen=True, slots=True)
class OrderRecoveryAnomaly:
    """Diagnostic précis et non destructif d'un élément nécessitant une réconciliation."""

    anomaly_type: RecoveryAnomalyType
    internal_uid: str
    inst_id: str
    ord_id: str
    cl_ord_id: str
    fill_uid: str
    needs_reconciliation: bool
    diagnostic: str


@dataclass(frozen=True, slots=True)
class PersistedTransitionRow:
    """Représentation typée d'une ligne de `exchange_order_transitions`."""

    id: int
    internal_uid: str
    seq: int
    from_state: str | None
    to_state: str
    trigger: str
    reason: str
    executed_contracts: Decimal
    reconciliation_version: int
    event_ts_ms: int | None


@dataclass(frozen=True, slots=True)
class PersistedFillRow:
    """Représentation typée d'une ligne de `exchange_processed_fills`."""

    exchange: str
    trading_mode: str
    fill_uid: str
    internal_uid: str
    inst_id: str
    ord_id: str
    bill_id: str
    trade_id: str
    normalized_fill: NormalizedFillEvent
    processed_at_ms: int


@dataclass(frozen=True, slots=True)
class LifecycleRecoveryReport:
    """Résultat déterministe de la restauration après redémarrage."""

    registry: OkxOrderLifecycleRegistry
    restored_order_uids: tuple[str, ...]
    quarantined_order_uids: tuple[str, ...]
    restored_fill_uids: tuple[str, ...]
    anomalies: tuple[OrderRecoveryAnomaly, ...]

    @property
    def is_clean(self) -> bool:
        return len(self.anomalies) == 0


# ==============================================================================
# Repository SQLite WAL transactionnel & couche de restauration (OKX B2.2.4)
# ==============================================================================


class OkxLifecycleRepository:
    """
    Repository SQLite WAL durable pour le cycle de vie des ordres et fills OKX Demo,
    adossé exclusivement à `data/exchange_journal_outbox.db` (ou un chemin temporaire isolé en test).
    """

    def __init__(
        self,
        *,
        sqlite_path: str = DEFAULT_EXCHANGE_OUTBOX_DB_PATH,
        busy_timeout_ms: int = 5000,
    ) -> None:
        self._sqlite_path = _validate_db_path_not_paper(sqlite_path)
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
            raise OkxLifecyclePersistenceError("OkxLifecycleRepository non initialisé.")
        return self._conn

    async def _run_db(self, fn: Callable[..., _T], *args: Any) -> _T:
        if self._executor is None:
            raise OkxLifecyclePersistenceError("OkxLifecycleRepository executor non initialisé.")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    def _init_sync(self) -> None:
        if self._conn is not None:
            return
        if self._sqlite_path != ":memory:":
            Path(self._sqlite_path).parent.mkdir(parents=True, exist_ok=True)
        # `isolation_level=None` permet un contrôle explicite et réel de `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK`.
        conn = sqlite3.connect(
            self._sqlite_path,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute(f"PRAGMA busy_timeout={self._busy_timeout_ms};")
        ensure_exchange_lifecycle_schema(conn)
        self._conn = conn

    async def initialize(self) -> None:
        """Ouvre la connexion SQLite WAL et s'assure de la présence non destructive des tables B2.2.4."""
        if self._conn is not None:
            return
        if self._executor is None:
            self._executor = ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix="okx-lifecycle-db",
            )
        async with self._db_lock:
            await self._run_db(self._init_sync)

    def _close_sync(self) -> None:
        if self._conn is not None:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            self._conn.close()
            self._conn = None

    async def close(self) -> None:
        """Ferme proprement la connexion SQLite et l'exécuteur associé."""
        async with self._db_lock:
            if self._executor is not None:
                await self._run_db(self._close_sync)
        if self._executor is not None:
            self._executor.shutdown(wait=True)
            self._executor = None

    # --------------------------------------------------------------------------
    # Utilitaires internes de résolution et d'écriture dans `BEGIN IMMEDIATE`
    # --------------------------------------------------------------------------

    @staticmethod
    def _find_order_row_in_tx(
        conn: sqlite3.Connection,
        *,
        internal_uid: str = "",
        exchange: str = "OKX",
        trading_mode: str = "demo",
        inst_id: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
    ) -> sqlite3.Row | None:
        uid = internal_uid.strip()
        if uid:
            row = conn.execute(
                """
                SELECT * FROM exchange_orders_lifecycle
                WHERE internal_uid = ? AND exchange = ? AND trading_mode = ?
                """,
                (uid, exchange, trading_mode),
            ).fetchone()
            return row

        inst = inst_id.strip().upper()
        oid = ord_id.strip()
        cid = cl_ord_id.strip()

        row_by_ord: sqlite3.Row | None = None
        row_by_cl: sqlite3.Row | None = None

        if oid:
            row_by_ord = conn.execute(
                """
                SELECT * FROM exchange_orders_lifecycle
                WHERE exchange = ? AND trading_mode = ? AND inst_id = ? AND ord_id = ?
                """,
                (exchange, trading_mode, inst, oid),
            ).fetchone()

        if cid:
            row_by_cl = conn.execute(
                """
                SELECT * FROM exchange_orders_lifecycle
                WHERE exchange = ? AND trading_mode = ? AND inst_id = ? AND cl_ord_id = ?
                """,
                (exchange, trading_mode, inst, cid),
            ).fetchone()

        if (
            row_by_ord is not None
            and row_by_cl is not None
            and str(row_by_ord["internal_uid"]) != str(row_by_cl["internal_uid"])
        ):
            raise OkxOrderIdentityConflictError(
                f"Collision d'identité SQLite sur '{inst}' : ord_id='{oid}' appartient à "
                f"'{row_by_ord['internal_uid']}' tandis que cl_ord_id='{cid}' appartient à "
                f"'{row_by_cl['internal_uid']}'."
            )

        return row_by_ord if row_by_ord is not None else row_by_cl

    @staticmethod
    def _check_incoming_fills_against_db_in_tx(
        conn: sqlite3.Connection,
        *,
        fills: Iterable[OkxFillData],
        target_internal_uid: str,
        exchange: str,
        trading_mode: str,
        agg: OkxOrderFillAggregator,
    ) -> None:
        """
        Vérifie dans la transaction qu'aucun des fills reçus n'est déjà enregistré
        au profit d'un autre ordre (`internal_uid` ou `ord_id` différent), et précharge
        les fills déjà connus pour cet ordre afin de garantir la déduplication durable.
        """
        for f in fills:
            f_uid = build_fill_uid(f)
            f_inst = f.inst_id.strip().upper()
            f_ord = f.ord_id.strip()
            f_bill = f.bill_id.strip()
            f_trade = f.trade_id.strip()

            existing = conn.execute(
                """
                SELECT * FROM exchange_processed_fills
                WHERE exchange = ? AND trading_mode = ? AND fill_uid = ?
                """,
                (exchange, trading_mode, f_uid),
            ).fetchone()

            if existing is None and f_bill:
                existing = conn.execute(
                    """
                    SELECT * FROM exchange_processed_fills
                    WHERE exchange = ? AND trading_mode = ? AND inst_id = ? AND bill_id = ?
                    """,
                    (exchange, trading_mode, f_inst, f_bill),
                ).fetchone()

            if existing is None and f_trade:
                existing = conn.execute(
                    """
                    SELECT * FROM exchange_processed_fills
                    WHERE exchange = ? AND trading_mode = ? AND inst_id = ? AND ord_id = ? AND trade_id = ?
                    """,
                    (exchange, trading_mode, f_inst, f_ord, f_trade),
                ).fetchone()

            if existing is not None:
                db_internal_uid = str(existing["internal_uid"])
                db_ord_id = str(existing["ord_id"])
                if db_internal_uid != target_internal_uid or db_ord_id != f_ord:
                    raise OkxPersistenceConflictError(
                        f"Conflit d'unicité de fill '{f_uid}' : déjà associé à l'ordre "
                        f"internal_uid='{db_internal_uid}' (ord_id='{db_ord_id}'), impossible de "
                        f"l'associer à '{target_internal_uid}' (ord_id='{f_ord}')."
                    )
                # S'assurer que l'agrégateur de la machine connaît ce fill
                norm_dict = _loads_no_float(str(existing["fill_json"]))
                agg.restore_checkpoint(
                    {
                        "version": OkxOrderFillAggregator.CHECKPOINT_VERSION,
                        "processed_fill_uids": [str(existing["fill_uid"])],
                        "fills": [norm_dict],
                    }
                )

    @staticmethod
    def _persist_machine_delta_in_tx(
        conn: sqlite3.Connection,
        *,
        machine: OkxOrderStateMachine,
        is_insert: bool,
        prev_transition_count: int,
        prev_fill_uids: set[str],
        processed_at_ms: int,
        before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
    ) -> None:
        snap = machine.snapshot()
        ident = snap.identity
        ckpt_dict = machine.export_checkpoint()
        ckpt_json = _dumps_no_float(ckpt_dict)
        reasons_json = _dumps_no_float(list(snap.inconsistency_reasons))
        needs_rec_int = 1 if snap.state == OrderLifecycleState.INCONSISTENT else 0

        # 1. Enregistrer les nouveaux fills acceptés et vérifier leur unicité au niveau SQLite
        if ident.ord_id:
            summary = machine._aggregator.summarize_order(
                ord_id=ident.ord_id,
                instrument=machine.instrument,
                cl_ord_id=ident.cl_ord_id,
            )
            for norm_fill in summary.fills:
                if norm_fill.fill_uid in prev_fill_uids:
                    continue
                fill_json = _dumps_no_float(norm_fill.to_checkpoint_dict())
                try:
                    conn.execute(
                        """
                        INSERT INTO exchange_processed_fills (
                            exchange, trading_mode, fill_uid, internal_uid,
                            inst_id, ord_id, bill_id, trade_id, fill_json, processed_at_ms
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            ident.exchange,
                            ident.trading_mode,
                            norm_fill.fill_uid,
                            ident.internal_uid,
                            ident.inst_id,
                            ident.ord_id,
                            norm_fill.bill_id,
                            norm_fill.trade_id,
                            fill_json,
                            processed_at_ms,
                        ),
                    )
                except sqlite3.IntegrityError as exc:
                    raise OkxPersistenceConflictError(
                        f"Violation d'unicité SQLite lors de l'insertion du fill '{norm_fill.fill_uid}' : {exc}"
                    ) from exc

        # 2. Insérer ou mettre à jour la ligne de cycle de vie de l'ordre
        try:
            if is_insert:
                conn.execute(
                    """
                    INSERT INTO exchange_orders_lifecycle (
                        internal_uid, exchange, trading_mode, inst_id, ord_id, cl_ord_id,
                        slot_id, client_trade_uid, algo_id, attach_algo_cl_ord_id, order_role,
                        state, reconciliation_version, needs_reconciliation,
                        checkpoint_json, inconsistency_reasons_json,
                        created_at_ms, updated_at_ms, terminal_at_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ident.internal_uid,
                        ident.exchange,
                        ident.trading_mode,
                        ident.inst_id,
                        ident.ord_id,
                        ident.cl_ord_id,
                        ident.slot_id,
                        ident.client_trade_uid,
                        ident.algo_id,
                        ident.attach_algo_cl_ord_id,
                        ident.order_role,
                        snap.state.value,
                        snap.reconciliation_version,
                        needs_rec_int,
                        ckpt_json,
                        reasons_json,
                        snap.created_at_ms,
                        snap.updated_at_ms,
                        snap.terminal_at_ms,
                    ),
                )
            else:
                cur = conn.execute(
                    """
                    UPDATE exchange_orders_lifecycle
                    SET ord_id = ?,
                        cl_ord_id = ?,
                        slot_id = ?,
                        client_trade_uid = ?,
                        algo_id = ?,
                        attach_algo_cl_ord_id = ?,
                        order_role = ?,
                        state = ?,
                        reconciliation_version = ?,
                        needs_reconciliation = CASE WHEN needs_reconciliation = 1 THEN 1 ELSE ? END,
                        checkpoint_json = ?,
                        inconsistency_reasons_json = ?,
                        created_at_ms = ?,
                        updated_at_ms = ?,
                        terminal_at_ms = ?
                    WHERE internal_uid = ?
                    """,
                    (
                        ident.ord_id,
                        ident.cl_ord_id,
                        ident.slot_id,
                        ident.client_trade_uid,
                        ident.algo_id,
                        ident.attach_algo_cl_ord_id,
                        ident.order_role,
                        snap.state.value,
                        snap.reconciliation_version,
                        needs_rec_int,
                        ckpt_json,
                        reasons_json,
                        snap.created_at_ms,
                        snap.updated_at_ms,
                        snap.terminal_at_ms,
                        ident.internal_uid,
                    ),
                )
                if cur.rowcount != 1:
                    raise OkxLifecyclePersistenceError(
                        f"Mise à jour impossible : ordre '{ident.internal_uid}' absent de exchange_orders_lifecycle."
                    )
        except sqlite3.IntegrityError as exc:
            raise OkxOrderIdentityConflictError(
                f"Collision d'identité SQLite sur l'ordre '{ident.internal_uid}' "
                f"(ord_id='{ident.ord_id}', cl_ord_id='{ident.cl_ord_id}') : {exc}"
            ) from exc

        # 3. Insérer uniquement les nouvelles transitions (séquence monotone stricte, zéro suppression)
        new_transitions = snap.transition_history[prev_transition_count:]
        for tr in new_transitions:
            try:
                conn.execute(
                    """
                    INSERT INTO exchange_order_transitions (
                        internal_uid, seq, from_state, to_state, trigger, reason,
                        executed_contracts, reconciliation_version, event_ts_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ident.internal_uid,
                        tr.seq,
                        tr.from_state.value if tr.from_state is not None else None,
                        tr.to_state.value,
                        tr.trigger,
                        tr.reason,
                        str(tr.executed_contracts),
                        tr.reconciliation_version,
                        tr.event_ts_ms,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise OkxLifecyclePersistenceError(
                    f"Violation de séquence sur exchange_order_transitions "
                    f"(internal_uid='{ident.internal_uid}', seq={tr.seq}) : {exc}"
                ) from exc

        # Hook optionnel de test pour simuler une panne/erreur juste avant `COMMIT`
        if before_commit_hook is not None:
            before_commit_hook(conn)

    # --------------------------------------------------------------------------
    # Opérations transactionnelles publiques (`BEGIN IMMEDIATE ... COMMIT`)
    # --------------------------------------------------------------------------

    def _create_order_sync(
        self,
        *,
        instrument: OkxSwapInstrument,
        side: str,
        requested_contracts: Decimal | str | int,
        cl_ord_id: str,
        ord_id: str,
        trading_mode: str | TradingEnvironment,
        exchange: str,
        ord_type: str,
        td_mode: str,
        pos_side: str,
        requested_price: Decimal | str | int | None,
        internal_uid: str,
        slot_id: str,
        client_trade_uid: str,
        algo_id: str,
        attach_algo_cl_ord_id: str,
        order_role: str,
        initial_state: OrderLifecycleState,
        created_at_ms: int | None,
        before_commit_hook: Callable[[sqlite3.Connection], None] | None,
        after_commit_hook: Callable[[], None] | None,
    ) -> OrderLifecycleSnapshot:
        conn = self._require_conn()
        mode_str, ex_str = _validate_mode_and_exchange(trading_mode, exchange)
        now_ms = created_at_ms if created_at_ms is not None else _now_ms()

        conn.execute("BEGIN IMMEDIATE")
        try:
            existing = self._find_order_row_in_tx(
                conn,
                exchange=ex_str,
                trading_mode=mode_str,
                inst_id=instrument.inst_id,
                ord_id=ord_id,
                cl_ord_id=cl_ord_id,
            )
            if existing is not None:
                # Si l'ordre existe déjà, restaurer et vérifier la cohérence (idempotence vs conflit)
                restored_ckpt = _loads_no_float(str(existing["checkpoint_json"]))
                existing_machine = OkxOrderStateMachine.from_checkpoint(
                    restored_ckpt,
                    instrument=instrument,
                )
                existing_snap = existing_machine.snapshot()
                probe = OkxOrderStateMachine.create(
                    instrument=instrument,
                    side=side,
                    requested_contracts=requested_contracts,
                    cl_ord_id=cl_ord_id or existing_machine.identity.cl_ord_id,
                    ord_id=ord_id or existing_machine.identity.ord_id,
                    trading_mode=mode_str,
                    exchange=ex_str,
                    ord_type=ord_type,
                    td_mode=td_mode,
                    pos_side=pos_side,
                    requested_price=requested_price,
                    internal_uid=existing_machine.identity.internal_uid,
                    slot_id=slot_id or existing_machine.identity.slot_id,
                    client_trade_uid=client_trade_uid or existing_machine.identity.client_trade_uid,
                    algo_id=algo_id or existing_machine.identity.algo_id,
                    attach_algo_cl_ord_id=attach_algo_cl_ord_id or existing_machine.identity.attach_algo_cl_ord_id,
                    order_role=order_role or existing_machine.identity.order_role,
                    initial_state=initial_state,
                    created_at_ms=created_at_ms,
                )
                if (
                    existing_snap.side != probe.snapshot().side
                    or existing_snap.requested_contracts != probe.snapshot().requested_contracts
                ):
                    raise OkxOrderIdentityConflictError(
                        f"Collision d'identité lors de create_order sur '{instrument.inst_id}' "
                        f"(ord_id='{ord_id}', cl_ord_id='{cl_ord_id}')."
                    )
                merged_ident = existing_machine.identity.merge_identifiers(
                    inst_id=instrument.inst_id,
                    ord_id=ord_id or None,
                    cl_ord_id=cl_ord_id or None,
                    slot_id=slot_id or None,
                    client_trade_uid=client_trade_uid or None,
                    algo_id=algo_id or None,
                    attach_algo_cl_ord_id=attach_algo_cl_ord_id or None,
                    order_role=order_role or None,
                )
                if merged_ident != existing_machine.identity:
                    existing_machine._identity = merged_ident
                    self._persist_machine_delta_in_tx(
                        conn,
                        machine=existing_machine,
                        is_insert=False,
                        prev_transition_count=len(existing_snap.transition_history),
                        prev_fill_uids=set(existing_snap.fill_uids),
                        processed_at_ms=now_ms,
                        before_commit_hook=before_commit_hook,
                    )
                conn.execute("COMMIT")
                snap_out = existing_machine.snapshot()
            else:
                machine = OkxOrderStateMachine.create(
                    instrument=instrument,
                    side=side,
                    requested_contracts=requested_contracts,
                    cl_ord_id=cl_ord_id,
                    ord_id=ord_id,
                    trading_mode=mode_str,
                    exchange=ex_str,
                    internal_uid=internal_uid,
                    slot_id=slot_id,
                    client_trade_uid=client_trade_uid,
                    algo_id=algo_id,
                    attach_algo_cl_ord_id=attach_algo_cl_ord_id,
                    order_role=order_role,
                    ord_type=ord_type,
                    td_mode=td_mode,
                    pos_side=pos_side,
                    requested_price=requested_price,
                    initial_state=initial_state,
                    created_at_ms=created_at_ms,
                )
                self._persist_machine_delta_in_tx(
                    conn,
                    machine=machine,
                    is_insert=True,
                    prev_transition_count=0,
                    prev_fill_uids=set(),
                    processed_at_ms=now_ms,
                    before_commit_hook=before_commit_hook,
                )
                conn.execute("COMMIT")
                snap_out = machine.snapshot()
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

        # Hook post-COMMIT (hors bloc ROLLBACK : simule un arrêt après validation SQLite et avant retour)
        if after_commit_hook is not None:
            after_commit_hook()
        return snap_out

    async def create_order(
        self,
        *,
        instrument: OkxSwapInstrument,
        side: str,
        requested_contracts: Decimal | str | int,
        cl_ord_id: str = "",
        ord_id: str = "",
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        ord_type: str = "limit",
        td_mode: str = "isolated",
        pos_side: str = "",
        requested_price: Decimal | str | int | None = None,
        internal_uid: str = "",
        slot_id: str = "",
        client_trade_uid: str = "",
        algo_id: str = "",
        attach_algo_cl_ord_id: str = "",
        order_role: str = "",
        initial_state: OrderLifecycleState = OrderLifecycleState.CREATED,
        created_at_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> OrderLifecycleSnapshot:
        """Crée et persiste atomiquement un ordre OKX et sa transition initiale (`seq=1`)."""
        async with self._db_lock:
            return await self._run_db(
                lambda: self._create_order_sync(
                    instrument=instrument,
                    side=side,
                    requested_contracts=requested_contracts,
                    cl_ord_id=cl_ord_id,
                    ord_id=ord_id,
                    trading_mode=trading_mode,
                    exchange=exchange,
                    ord_type=ord_type,
                    td_mode=td_mode,
                    pos_side=pos_side,
                    requested_price=requested_price,
                    internal_uid=internal_uid,
                    slot_id=slot_id,
                    client_trade_uid=client_trade_uid,
                    algo_id=algo_id,
                    attach_algo_cl_ord_id=attach_algo_cl_ord_id,
                    order_role=order_role,
                    initial_state=initial_state,
                    created_at_ms=created_at_ms,
                    before_commit_hook=_before_commit_hook,
                    after_commit_hook=_after_commit_hook,
                )
            )

    def _mutate_existing_order_sync(
        self,
        *,
        instrument: OkxSwapInstrument,
        mutation_fn: Callable[[OkxOrderStateMachine], LifecycleUpdateResult],
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        incoming_fills: Iterable[OkxFillData] = (),
        auto_create_from_order: OkxOrderData | None = None,
        processed_at_ms: int | None = None,
        before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        after_commit_hook: Callable[[], None] | None = None,
    ) -> LifecycleUpdateResult:
        conn = self._require_conn()
        mode_str, ex_str = _validate_mode_and_exchange(trading_mode, exchange)
        fill_list = list(incoming_fills)
        proc_ts = processed_at_ms if processed_at_ms is not None else _now_ms()

        conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._find_order_row_in_tx(
                conn,
                internal_uid=internal_uid,
                exchange=ex_str,
                trading_mode=mode_str,
                inst_id=instrument.inst_id,
                ord_id=ord_id,
                cl_ord_id=cl_ord_id,
            )

            is_insert = False
            if row is None:
                if auto_create_from_order is None:
                    raise OkxOrderNotFoundError(
                        f"Ordre introuvable dans exchange_orders_lifecycle "
                        f"(internal_uid='{internal_uid}', inst_id='{instrument.inst_id}', "
                        f"ord_id='{ord_id}', cl_ord_id='{cl_ord_id}')."
                    )
                is_insert = True
                machine = OkxOrderStateMachine.create(
                    instrument=instrument,
                    side=auto_create_from_order.side,
                    requested_contracts=auto_create_from_order.sz,
                    cl_ord_id=auto_create_from_order.cl_ord_id,
                    ord_id=auto_create_from_order.ord_id,
                    trading_mode=mode_str,
                    exchange=ex_str,
                    ord_type=auto_create_from_order.ord_type,
                    td_mode=auto_create_from_order.td_mode or "isolated",
                    pos_side=auto_create_from_order.pos_side,
                    requested_price=auto_create_from_order.px,
                    initial_state=OrderLifecycleState.UNKNOWN,
                    created_at_ms=auto_create_from_order.c_time_ms,
                )
                prev_transition_count = 0
                prev_fill_uids: set[str] = set()
            else:
                ckpt_dict = _loads_no_float(str(row["checkpoint_json"]))
                machine = OkxOrderStateMachine.from_checkpoint(
                    ckpt_dict,
                    instrument=instrument,
                )
                snap_before = machine.snapshot()
                prev_transition_count = len(snap_before.transition_history)
                prev_fill_uids = set(snap_before.fill_uids)

            if fill_list:
                self._check_incoming_fills_against_db_in_tx(
                    conn,
                    fills=fill_list,
                    target_internal_uid=machine.identity.internal_uid,
                    exchange=ex_str,
                    trading_mode=mode_str,
                    agg=machine._aggregator,
                )
                # Mettre à jour `prev_fill_uids` avec les fills déjà enregistrés en base pour cet ordre
                prev_fill_uids = set(machine._aggregator.processed_fill_uids)

            result = mutation_fn(machine)

            self._persist_machine_delta_in_tx(
                conn,
                machine=machine,
                is_insert=is_insert,
                prev_transition_count=prev_transition_count,
                prev_fill_uids=prev_fill_uids,
                processed_at_ms=proc_ts,
                before_commit_hook=before_commit_hook,
            )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

        # Hook post-COMMIT (hors bloc ROLLBACK : simule un arrêt brutal après COMMIT et avant retour)
        if after_commit_hook is not None:
            after_commit_hook()
        return result

    async def mark_accepted(
        self,
        *,
        instrument: OkxSwapInstrument,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        event_ts_ms: int | None = None,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> LifecycleUpdateResult:
        """Persiste atomiquement l'acceptation d'un ordre (et l'enrichissement éventuel `cl_ord_id -> ord_id`)."""
        async with self._db_lock:
            return await self._run_db(
                lambda: self._mutate_existing_order_sync(
                    instrument=instrument,
                    internal_uid=internal_uid,
                    ord_id=ord_id,
                    cl_ord_id=cl_ord_id,
                    trading_mode=trading_mode,
                    exchange=exchange,
                    mutation_fn=lambda m: m.mark_accepted(
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        event_ts_ms=event_ts_ms,
                    ),
                    before_commit_hook=_before_commit_hook,
                    after_commit_hook=_after_commit_hook,
                )
            )

    async def mark_unknown(
        self,
        *,
        instrument: OkxSwapInstrument,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        reason: str = "Résultat de soumission inconnu; réconciliation requise",
        event_ts_ms: int | None = None,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
    ) -> LifecycleUpdateResult:
        """Persiste UNKNOWN après un résultat réseau ambigu, sans jamais resoumettre."""
        async with self._db_lock:
            return await self._run_db(
                lambda: self._mutate_existing_order_sync(
                    instrument=instrument,
                    internal_uid=internal_uid,
                    ord_id=ord_id,
                    cl_ord_id=cl_ord_id,
                    trading_mode=trading_mode,
                    exchange=exchange,
                    mutation_fn=lambda m: m.mark_unknown(reason=reason, event_ts_ms=event_ts_ms),
                )
            )

    async def request_cancel(
        self,
        *,
        instrument: OkxSwapInstrument,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        reason: str = "Demande d'annulation initiée",
        event_ts_ms: int | None = None,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> LifecycleUpdateResult:
        async with self._db_lock:
            return await self._run_db(
                lambda: self._mutate_existing_order_sync(
                    instrument=instrument,
                    internal_uid=internal_uid,
                    ord_id=ord_id,
                    cl_ord_id=cl_ord_id,
                    trading_mode=trading_mode,
                    exchange=exchange,
                    mutation_fn=lambda m: m.request_cancel(
                        reason=reason,
                        event_ts_ms=event_ts_ms,
                    ),
                    before_commit_hook=_before_commit_hook,
                    after_commit_hook=_after_commit_hook,
                )
            )

    async def mark_rejected(
        self,
        *,
        instrument: OkxSwapInstrument,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        reason: str = "Ordre rejeté par OKX",
        event_ts_ms: int | None = None,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> LifecycleUpdateResult:
        async with self._db_lock:
            return await self._run_db(
                lambda: self._mutate_existing_order_sync(
                    instrument=instrument,
                    internal_uid=internal_uid,
                    ord_id=ord_id,
                    cl_ord_id=cl_ord_id,
                    trading_mode=trading_mode,
                    exchange=exchange,
                    mutation_fn=lambda m: m.mark_rejected(
                        reason=reason,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        event_ts_ms=event_ts_ms,
                    ),
                    before_commit_hook=_before_commit_hook,
                    after_commit_hook=_after_commit_hook,
                )
            )

    async def mark_expired(
        self,
        *,
        instrument: OkxSwapInstrument,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        reason: str = "Ordre expiré",
        event_ts_ms: int | None = None,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> LifecycleUpdateResult:
        async with self._db_lock:
            return await self._run_db(
                lambda: self._mutate_existing_order_sync(
                    instrument=instrument,
                    internal_uid=internal_uid,
                    ord_id=ord_id,
                    cl_ord_id=cl_ord_id,
                    trading_mode=trading_mode,
                    exchange=exchange,
                    mutation_fn=lambda m: m.mark_expired(
                        reason=reason,
                        event_ts_ms=event_ts_ms,
                    ),
                    before_commit_hook=_before_commit_hook,
                    after_commit_hook=_after_commit_hook,
                )
            )

    async def apply_fill(
        self,
        *,
        instrument: OkxSwapInstrument,
        fill: OkxFillData,
        internal_uid: str = "",
        expect_complete_fills: bool = False,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        processed_at_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> LifecycleUpdateResult:
        """Persiste atomiquement un fill unique, la mise à jour du checkpoint et la transition éventuelle."""
        return await self.apply_fills(
            instrument=instrument,
            fills=[fill],
            internal_uid=internal_uid,
            ord_id=fill.ord_id,
            cl_ord_id=fill.cl_ord_id,
            expect_complete_fills=expect_complete_fills,
            trading_mode=trading_mode,
            exchange=exchange,
            processed_at_ms=processed_at_ms,
            _before_commit_hook=_before_commit_hook,
            _after_commit_hook=_after_commit_hook,
        )

    async def apply_fills(
        self,
        *,
        instrument: OkxSwapInstrument,
        fills: Iterable[OkxFillData],
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        expect_complete_fills: bool = False,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        processed_at_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> LifecycleUpdateResult:
        fill_list = list(fills)
        resolved_ord = ord_id or (fill_list[0].ord_id if fill_list else "")
        resolved_cl = cl_ord_id or (fill_list[0].cl_ord_id if fill_list else "")

        async with self._db_lock:
            return await self._run_db(
                lambda: self._mutate_existing_order_sync(
                    instrument=instrument,
                    internal_uid=internal_uid,
                    ord_id=resolved_ord,
                    cl_ord_id=resolved_cl,
                    trading_mode=trading_mode,
                    exchange=exchange,
                    incoming_fills=fill_list,
                    processed_at_ms=processed_at_ms,
                    mutation_fn=lambda m: m.apply_fills(
                        fill_list,
                        expect_complete_fills=expect_complete_fills,
                    ),
                    before_commit_hook=_before_commit_hook,
                    after_commit_hook=_after_commit_hook,
                )
            )

    async def apply_order_snapshot(
        self,
        *,
        instrument: OkxSwapInstrument,
        order: OkxOrderData,
        internal_uid: str = "",
        expect_complete_fills: bool = False,
        auto_register_unknown: bool = False,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> LifecycleUpdateResult:
        """Applique et persiste atomiquement un snapshot `OkxOrderData`."""
        return await self.apply_exchange_update(
            instrument=instrument,
            order=order,
            fills=None,
            internal_uid=internal_uid,
            expect_complete_fills=expect_complete_fills,
            auto_register_unknown=auto_register_unknown,
            trading_mode=trading_mode,
            exchange=exchange,
            _before_commit_hook=_before_commit_hook,
            _after_commit_hook=_after_commit_hook,
        )

    async def apply_exchange_update(
        self,
        *,
        instrument: OkxSwapInstrument,
        order: OkxOrderData,
        fills: Iterable[OkxFillData] | None = None,
        internal_uid: str = "",
        expect_complete_fills: bool = True,
        auto_register_unknown: bool = False,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        processed_at_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> LifecycleUpdateResult:
        """
        Transaction atomique complète (`BEGIN IMMEDIATE`) combinant l'enregistrement des fills,
        la réconciliation de `order`, la mise à jour de `exchange_orders_lifecycle` et l'ajout
        des transitions dans `exchange_order_transitions`.
        """
        fill_list = list(fills) if fills is not None else None
        async with self._db_lock:
            return await self._run_db(
                lambda: self._mutate_existing_order_sync(
                    instrument=instrument,
                    internal_uid=internal_uid,
                    ord_id=order.ord_id,
                    cl_ord_id=order.cl_ord_id,
                    trading_mode=trading_mode,
                    exchange=exchange,
                    incoming_fills=fill_list or (),
                    auto_create_from_order=order if auto_register_unknown else None,
                    processed_at_ms=processed_at_ms,
                    mutation_fn=lambda m: m.apply_exchange_update(
                        order=order,
                        fills=fill_list,
                        expect_complete_fills=expect_complete_fills,
                    ),
                    before_commit_hook=_before_commit_hook,
                    after_commit_hook=_after_commit_hook,
                )
            )

    def _get_order_checkpoint_sync(
        self,
        internal_uid: str,
        trading_mode: str,
        exchange: str,
    ) -> dict[str, Any] | None:
        conn = self._require_conn()
        row = conn.execute(
            """
            SELECT checkpoint_json FROM exchange_orders_lifecycle
            WHERE internal_uid = ? AND exchange = ? AND trading_mode = ?
            """,
            (internal_uid.strip(), exchange, trading_mode),
        ).fetchone()
        if row is None:
            return None
        parsed = _loads_no_float(str(row["checkpoint_json"]))
        if not isinstance(parsed, dict):
            raise OkxLifecyclePersistenceError("checkpoint_json invalide.")
        return parsed

    async def get_order_checkpoint(
        self,
        internal_uid: str,
        *,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
    ) -> dict[str, Any] | None:
        mode_str, ex_str = _validate_mode_and_exchange(trading_mode, exchange)
        async with self._db_lock:
            return await self._run_db(
                self._get_order_checkpoint_sync,
                internal_uid,
                mode_str,
                ex_str,
            )

    def _get_order_checkpoint_by_client_id_sync(
        self, inst_id: str, cl_ord_id: str, trading_mode: str, exchange: str
    ) -> dict[str, Any] | None:
        conn = self._require_conn()
        row = conn.execute(
            """SELECT checkpoint_json FROM exchange_orders_lifecycle
               WHERE exchange = ? AND trading_mode = ? AND inst_id = ? AND cl_ord_id = ?""",
            (exchange, trading_mode, inst_id.strip().upper(), cl_ord_id.strip()),
        ).fetchone()
        if row is None:
            return None
        parsed = _loads_no_float(str(row["checkpoint_json"]))
        if not isinstance(parsed, dict):
            raise OkxLifecyclePersistenceError("checkpoint_json invalide.")
        return parsed

    async def get_order_checkpoint_by_client_id(
        self,
        *,
        inst_id: str,
        cl_ord_id: str,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
    ) -> dict[str, Any] | None:
        mode_str, ex_str = _validate_mode_and_exchange(trading_mode, exchange)
        async with self._db_lock:
            return await self._run_db(
                self._get_order_checkpoint_by_client_id_sync,
                inst_id,
                cl_ord_id,
                mode_str,
                ex_str,
            )

    def _get_active_order_checkpoints_by_slot_sync(
        self, slot_id: str, inst_id: str, trading_mode: str, exchange: str
    ) -> tuple[dict[str, Any], ...]:
        conn = self._require_conn()
        rows = conn.execute(
            """SELECT checkpoint_json FROM exchange_orders_lifecycle
               WHERE exchange = ? AND trading_mode = ? AND inst_id = ?""",
            (exchange, trading_mode, inst_id.strip().upper()),
        ).fetchall()
        active_states = {"CREATED", "PENDING", "PARTIALLY_FILLED", "CANCEL_PENDING", "UNKNOWN"}
        result: list[dict[str, Any]] = []
        for row in rows:
            parsed = _loads_no_float(str(row["checkpoint_json"]))
            if not isinstance(parsed, dict):
                continue
            identity = parsed.get("identity", {})
            state = str(parsed.get("state", ""))
            if identity.get("slot_id") == slot_id and state in active_states:
                result.append(parsed)
        return tuple(result)

    async def get_active_order_checkpoints_by_slot(
        self,
        *,
        slot_id: str,
        inst_id: str,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
    ) -> tuple[dict[str, Any], ...]:
        mode_str, ex_str = _validate_mode_and_exchange(trading_mode, exchange)
        async with self._db_lock:
            return await self._run_db(
                self._get_active_order_checkpoints_by_slot_sync,
                slot_id,
                inst_id,
                mode_str,
                ex_str,
            )

    def _get_all_active_order_checkpoints_sync(
        self, trading_mode: str, exchange: str
    ) -> tuple[dict[str, Any], ...]:
        conn = self._require_conn()
        rows = conn.execute(
            """SELECT checkpoint_json FROM exchange_orders_lifecycle
               WHERE exchange = ? AND trading_mode = ?
                 AND state IN ('CREATED', 'PENDING', 'PARTIALLY_FILLED', 'CANCEL_PENDING', 'UNKNOWN')
               ORDER BY created_at_ms ASC""",
            (exchange, trading_mode),
        ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            parsed = _loads_no_float(str(row["checkpoint_json"]))
            if isinstance(parsed, dict):
                out.append(parsed)
        return tuple(out)

    async def get_all_active_order_checkpoints(
        self,
        *,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
    ) -> tuple[dict[str, Any], ...]:
        """Retourne tous les checkpoints SQLite d'ordres non terminaux ou `UNKNOWN` à réconcilier."""
        mode_str, ex_str = _validate_mode_and_exchange(trading_mode, exchange)
        async with self._db_lock:
            return await self._run_db(
                self._get_all_active_order_checkpoints_sync,
                mode_str,
                ex_str,
            )

    # --------------------------------------------------------------------------
    # Consultations d'audit et restauration déterministe après redémarrage
    # --------------------------------------------------------------------------

    def _get_order_transitions_sync(self, internal_uid: str) -> tuple[PersistedTransitionRow, ...]:
        conn = self._require_conn()
        rows = conn.execute(
            """
            SELECT * FROM exchange_order_transitions
            WHERE internal_uid = ?
            ORDER BY seq ASC
            """,
            (internal_uid.strip(),),
        ).fetchall()
        return tuple(
            PersistedTransitionRow(
                id=int(r["id"]),
                internal_uid=str(r["internal_uid"]),
                seq=int(r["seq"]),
                from_state=str(r["from_state"]) if r["from_state"] is not None else None,
                to_state=str(r["to_state"]),
                trigger=str(r["trigger"]),
                reason=str(r["reason"]),
                executed_contracts=Decimal(str(r["executed_contracts"])),
                reconciliation_version=int(r["reconciliation_version"]),
                event_ts_ms=int(r["event_ts_ms"]) if r["event_ts_ms"] is not None else None,
            )
            for r in rows
        )

    async def get_order_transitions(self, internal_uid: str) -> tuple[PersistedTransitionRow, ...]:
        async with self._db_lock:
            return await self._run_db(self._get_order_transitions_sync, internal_uid)

    def _get_processed_fills_sync(
        self,
        internal_uid: str | None,
        trading_mode: str,
        exchange: str,
    ) -> tuple[PersistedFillRow, ...]:
        conn = self._require_conn()
        if internal_uid is not None:
            rows = conn.execute(
                """
                SELECT * FROM exchange_processed_fills
                WHERE exchange = ? AND trading_mode = ? AND internal_uid = ?
                ORDER BY processed_at_ms ASC, fill_uid ASC
                """,
                (exchange, trading_mode, internal_uid.strip()),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT * FROM exchange_processed_fills
                WHERE exchange = ? AND trading_mode = ?
                ORDER BY processed_at_ms ASC, fill_uid ASC
                """,
                (exchange, trading_mode),
            ).fetchall()

        out: list[PersistedFillRow] = []
        for r in rows:
            norm = NormalizedFillEvent.from_checkpoint_dict(_loads_no_float(str(r["fill_json"])))
            out.append(
                PersistedFillRow(
                    exchange=str(r["exchange"]),
                    trading_mode=str(r["trading_mode"]),
                    fill_uid=str(r["fill_uid"]),
                    internal_uid=str(r["internal_uid"]),
                    inst_id=str(r["inst_id"]),
                    ord_id=str(r["ord_id"]),
                    bill_id=str(r["bill_id"]),
                    trade_id=str(r["trade_id"]),
                    normalized_fill=norm,
                    processed_at_ms=int(r["processed_at_ms"]),
                )
            )
        return tuple(out)

    async def get_processed_fills(
        self,
        *,
        internal_uid: str | None = None,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
    ) -> tuple[PersistedFillRow, ...]:
        mode_str, ex_str = _validate_mode_and_exchange(trading_mode, exchange)
        async with self._db_lock:
            return await self._run_db(
                self._get_processed_fills_sync,
                internal_uid,
                mode_str,
                ex_str,
            )

    def _restore_state_sync(
        self,
        *,
        instruments_by_id: Mapping[str, OkxSwapInstrument],
        include_terminal: bool,
        trading_mode: str,
        exchange: str,
        mark_anomalies_in_db: bool,
    ) -> LifecycleRecoveryReport:
        conn = self._require_conn()
        anomalies: list[OrderRecoveryAnomaly] = []
        quarantined_uids: list[str] = []
        uids_to_flag_in_db: set[str] = set()

        def _quarantine(anomaly: OrderRecoveryAnomaly, *, exists_in_orders_table: bool) -> None:
            anomalies.append(anomaly)
            if anomaly.internal_uid and anomaly.internal_uid not in quarantined_uids:
                quarantined_uids.append(anomaly.internal_uid)
            if exists_in_orders_table and anomaly.internal_uid:
                uids_to_flag_in_db.add(anomaly.internal_uid)

        # 1. Charger les 3 tables pour (exchange, trading_mode)
        order_rows = conn.execute(
            """
            SELECT * FROM exchange_orders_lifecycle
            WHERE exchange = ? AND trading_mode = ?
            ORDER BY COALESCE(created_at_ms, 0) ASC, internal_uid ASC
            """,
            (exchange, trading_mode),
        ).fetchall()
        orders_by_uid: dict[str, sqlite3.Row] = {str(r["internal_uid"]): r for r in order_rows}

        all_transition_rows = conn.execute(
            """
            SELECT * FROM exchange_order_transitions
            ORDER BY internal_uid ASC, seq ASC
            """
        ).fetchall()
        transitions_by_uid: dict[str, list[sqlite3.Row]] = {}
        for tr_row in all_transition_rows:
            t_uid = str(tr_row["internal_uid"])
            transitions_by_uid.setdefault(t_uid, []).append(tr_row)

        fill_rows = conn.execute(
            """
            SELECT * FROM exchange_processed_fills
            WHERE exchange = ? AND trading_mode = ?
            ORDER BY processed_at_ms ASC, fill_uid ASC
            """,
            (exchange, trading_mode),
        ).fetchall()

        registry = OkxOrderLifecycleRegistry()
        valid_fills_by_uid: dict[str, NormalizedFillEvent] = {}
        fill_uids_by_order_uid: dict[str, list[str]] = {}

        # 2. Vérifier tous les fills persistés, détecter les fills orphelins ou corrompus,
        #    et précharger tous les fills valides dans l'agrégateur partagé du registre.
        for f_row in fill_rows:
            f_uid = str(f_row["fill_uid"])
            f_order_uid = str(f_row["internal_uid"])
            f_inst = str(f_row["inst_id"])
            f_ord_id = str(f_row["ord_id"])
            order_exists = f_order_uid in orders_by_uid

            try:
                norm_fill = NormalizedFillEvent.from_checkpoint_dict(
                    _loads_no_float(str(f_row["fill_json"]))
                )
            except Exception as exc:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.PARTIAL_DB_INCONSISTENCY,
                        internal_uid=f_order_uid,
                        inst_id=f_inst,
                        ord_id=f_ord_id,
                        cl_ord_id="",
                        fill_uid=f_uid,
                        needs_reconciliation=True,
                        diagnostic=f"fill_json corrompu pour '{f_uid}' : {exc}",
                    ),
                    exists_in_orders_table=order_exists,
                )
                continue

            if norm_fill.fill_uid != f_uid or norm_fill.inst_id != f_inst or norm_fill.ord_id != f_ord_id:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.PARTIAL_DB_INCONSISTENCY,
                        internal_uid=f_order_uid,
                        inst_id=f_inst,
                        ord_id=f_ord_id,
                        cl_ord_id="",
                        fill_uid=f_uid,
                        needs_reconciliation=True,
                        diagnostic=(
                            f"Incohérence colonnes vs fill_json pour '{f_uid}' : "
                            f"colonnes=({f_inst}, {f_ord_id}) vs json=({norm_fill.inst_id}, {norm_fill.ord_id})."
                        ),
                    ),
                    exists_in_orders_table=order_exists,
                )

            # Mémoriser dans l'agrégateur partagé pour empêcher tout recomptage futur même si orphelin
            try:
                registry._aggregator.restore_checkpoint(
                    {
                        "version": OkxOrderFillAggregator.CHECKPOINT_VERSION,
                        "processed_fill_uids": [norm_fill.fill_uid],
                        "fills": [norm_fill.to_checkpoint_dict()],
                    }
                )
                valid_fills_by_uid[norm_fill.fill_uid] = norm_fill
            except Exception as exc:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.PARTIAL_DB_INCONSISTENCY,
                        internal_uid=f_order_uid,
                        inst_id=f_inst,
                        ord_id=f_ord_id,
                        cl_ord_id="",
                        fill_uid=f_uid,
                        needs_reconciliation=True,
                        diagnostic=f"Conflit d'agrégateur à la restauration du fill '{f_uid}' : {exc}",
                    ),
                    exists_in_orders_table=order_exists,
                )
                continue

            if not order_exists:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.ORPHAN_FILL,
                        internal_uid=f_order_uid,
                        inst_id=f_inst,
                        ord_id=f_ord_id,
                        cl_ord_id="",
                        fill_uid=f_uid,
                        needs_reconciliation=True,
                        diagnostic=(
                            f"Fill orphelin '{f_uid}' (ord_id='{f_ord_id}') : internal_uid='{f_order_uid}' "
                            "absent de exchange_orders_lifecycle."
                        ),
                    ),
                    exists_in_orders_table=False,
                )
            else:
                fill_uids_by_order_uid.setdefault(f_order_uid, []).append(f_uid)

        # 3. Détecter les transitions orphelines dont le checkpoint / ligne d'ordre est manquant
        #    (filtrer uniquement celles qui n'appartiennent à aucun ordre d'un autre mode dans la table)
        all_existing_order_uids = {
            str(r["internal_uid"])
            for r in conn.execute("SELECT internal_uid FROM exchange_orders_lifecycle").fetchall()
        }
        for tr_uid, tr_list in sorted(transitions_by_uid.items()):
            if tr_uid not in all_existing_order_uids:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.MISSING_CHECKPOINT,
                        internal_uid=tr_uid,
                        inst_id="",
                        ord_id="",
                        cl_ord_id="",
                        fill_uid="",
                        needs_reconciliation=True,
                        diagnostic=(
                            f"Checkpoint manquant : {len(tr_list)} transition(s) trouvée(s) dans "
                            f"exchange_order_transitions pour internal_uid='{tr_uid}' sans entrée "
                            "dans exchange_orders_lifecycle."
                        ),
                    ),
                    exists_in_orders_table=False,
                )

        # 4. Valider et restaurer chaque ordre de `exchange_orders_lifecycle`
        restored_uids: list[str] = []
        seen_ord_keys: dict[tuple[str, str], str] = {}
        seen_cl_keys: dict[tuple[str, str], str] = {}

        for o_row in order_rows:
            uid = str(o_row["internal_uid"])
            inst_id = str(o_row["inst_id"]).strip().upper()
            ord_id = str(o_row["ord_id"]).strip()
            cl_ord_id = str(o_row["cl_ord_id"]).strip()
            col_state = str(o_row["state"]).strip()
            col_ver = int(o_row["reconciliation_version"])
            raw_ckpt_str = str(o_row["checkpoint_json"])

            # 4a. Checkpoint vide / absent
            if not raw_ckpt_str.strip() or raw_ckpt_str.strip() == "{}":
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.MISSING_CHECKPOINT,
                        internal_uid=uid,
                        inst_id=inst_id,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        fill_uid="",
                        needs_reconciliation=True,
                        diagnostic=f"checkpoint_json vide ou manquant pour l'ordre '{uid}'.",
                    ),
                    exists_in_orders_table=True,
                )
                continue

            # 4b. Désérialisation stricte du checkpoint (JSON valide + zéro float)
            try:
                ckpt_dict = _loads_no_float(raw_ckpt_str)
                if not isinstance(ckpt_dict, Mapping) or "identity" not in ckpt_dict or "quantities" not in ckpt_dict:
                    raise ValueError("Structure de checkpoint incomplète.")
            except Exception as exc:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.CORRUPT_CHECKPOINT_JSON,
                        internal_uid=uid,
                        inst_id=inst_id,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        fill_uid="",
                        needs_reconciliation=True,
                        diagnostic=f"checkpoint_json corrompu pour l'ordre '{uid}' : {exc}",
                    ),
                    exists_in_orders_table=True,
                )
                continue

            # 4c. Disponibilité des métadonnées d'instrument
            inst = instruments_by_id.get(inst_id)
            if inst is None:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.MISSING_INSTRUMENT,
                        internal_uid=uid,
                        inst_id=inst_id,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        fill_uid="",
                        needs_reconciliation=True,
                        diagnostic=f"Instrument '{inst_id}' absent de instruments_by_id pour restaurer '{uid}'.",
                    ),
                    exists_in_orders_table=True,
                )
                continue

            # 4d. Instanciation de la machine depuis le checkpoint
            try:
                machine = OkxOrderStateMachine.from_checkpoint(
                    ckpt_dict,
                    instrument=inst,
                    shared_aggregator=registry._aggregator,
                )
            except Exception as exc:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.CORRUPT_CHECKPOINT_JSON,
                        internal_uid=uid,
                        inst_id=inst_id,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        fill_uid="",
                        needs_reconciliation=True,
                        diagnostic=f"Échec de reconstruction de OkxOrderStateMachine pour '{uid}' : {exc}",
                    ),
                    exists_in_orders_table=True,
                )
                continue

            snap = machine.snapshot()

            # 4e. Cohérence entre colonnes SQL et identité / état du checkpoint + collisions
            if (
                snap.identity.internal_uid != uid
                or snap.identity.inst_id != inst_id
                or snap.identity.ord_id != ord_id
                or snap.identity.cl_ord_id != cl_ord_id
            ):
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.IDENTITY_COLLISION,
                        internal_uid=uid,
                        inst_id=inst_id,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        fill_uid="",
                        needs_reconciliation=True,
                        diagnostic=(
                            f"Divergence d'identité entre colonnes SQL ({inst_id}, ord={ord_id}, cl={cl_ord_id}) "
                            f"et checkpoint ({snap.identity.inst_id}, ord={snap.identity.ord_id}, cl={snap.identity.cl_ord_id})."
                        ),
                    ),
                    exists_in_orders_table=True,
                )
                continue

            if ord_id:
                prev_owner = seen_ord_keys.get((inst_id, ord_id))
                if prev_owner is not None and prev_owner != uid:
                    _quarantine(
                        OrderRecoveryAnomaly(
                            anomaly_type=RecoveryAnomalyType.IDENTITY_COLLISION,
                            internal_uid=uid,
                            inst_id=inst_id,
                            ord_id=ord_id,
                            cl_ord_id=cl_ord_id,
                            fill_uid="",
                            needs_reconciliation=True,
                            diagnostic=f"Collision d'ord_id='{ord_id}' entre '{prev_owner}' et '{uid}'.",
                        ),
                        exists_in_orders_table=True,
                    )
                    continue
                seen_ord_keys[(inst_id, ord_id)] = uid

            if cl_ord_id:
                prev_cl_owner = seen_cl_keys.get((inst_id, cl_ord_id))
                if prev_cl_owner is not None and prev_cl_owner != uid:
                    _quarantine(
                        OrderRecoveryAnomaly(
                            anomaly_type=RecoveryAnomalyType.IDENTITY_COLLISION,
                            internal_uid=uid,
                            inst_id=inst_id,
                            ord_id=ord_id,
                            cl_ord_id=cl_ord_id,
                            fill_uid="",
                            needs_reconciliation=True,
                            diagnostic=f"Collision de cl_ord_id='{cl_ord_id}' entre '{prev_cl_owner}' et '{uid}'.",
                        ),
                        exists_in_orders_table=True,
                    )
                    continue
                seen_cl_keys[(inst_id, cl_ord_id)] = uid

            if snap.state.value != col_state or snap.reconciliation_version != col_ver:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.PARTIAL_DB_INCONSISTENCY,
                        internal_uid=uid,
                        inst_id=inst_id,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        fill_uid="",
                        needs_reconciliation=True,
                        diagnostic=(
                            f"Incohérence colonnes SQL (state={col_state}, ver={col_ver}) vs "
                            f"checkpoint (state={snap.state.value}, ver={snap.reconciliation_version})."
                        ),
                    ),
                    exists_in_orders_table=True,
                )
                continue

            # 4f. Cohérence complète de l'historique des transitions (`exchange_order_transitions`)
            db_trs = transitions_by_uid.get(uid, [])
            ckpt_trs = snap.transition_history
            expected_seqs = list(range(1, len(ckpt_trs) + 1))
            actual_seqs = [int(r["seq"]) for r in db_trs]

            transitions_match = (
                len(db_trs) > 0
                and len(db_trs) == len(ckpt_trs)
                and actual_seqs == expected_seqs
                and str(db_trs[-1]["to_state"]) == col_state
                and all(
                    str(db_r["to_state"]) == ck_t.to_state.value
                    and (
                        (db_r["from_state"] is None and ck_t.from_state is None)
                        or (
                            db_r["from_state"] is not None
                            and ck_t.from_state is not None
                            and str(db_r["from_state"]) == ck_t.from_state.value
                        )
                    )
                    and Decimal(str(db_r["executed_contracts"])) == ck_t.executed_contracts
                    for db_r, ck_t in zip(db_trs, ckpt_trs)
                )
            )
            if not transitions_match:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.MISSING_TRANSITION,
                        internal_uid=uid,
                        inst_id=inst_id,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        fill_uid="",
                        needs_reconciliation=True,
                        diagnostic=(
                            f"Historique de transitions manquant ou incohérent pour '{uid}' : "
                            f"seqs_db={actual_seqs} vs attendu={expected_seqs}."
                        ),
                    ),
                    exists_in_orders_table=True,
                )
                continue

            # 4g. Cohérence croisée avec `exchange_processed_fills`
            db_order_fills = set(fill_uids_by_order_uid.get(uid, ()))
            ckpt_order_fills = set(snap.fill_uids)
            missing_in_db = sorted(ckpt_order_fills - db_order_fills)
            extra_in_db = sorted(db_order_fills - ckpt_order_fills)

            if missing_in_db:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.MISSING_PERSISTED_FILL,
                        internal_uid=uid,
                        inst_id=inst_id,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        fill_uid=missing_in_db[0],
                        needs_reconciliation=True,
                        diagnostic=(
                            f"Fill(s) référencé(s) dans le checkpoint de '{uid}' mais absent(s) de "
                            f"exchange_processed_fills : {missing_in_db}."
                        ),
                    ),
                    exists_in_orders_table=True,
                )
                continue

            if extra_in_db:
                _quarantine(
                    OrderRecoveryAnomaly(
                        anomaly_type=RecoveryAnomalyType.ORPHAN_FILL,
                        internal_uid=uid,
                        inst_id=inst_id,
                        ord_id=ord_id,
                        cl_ord_id=cl_ord_id,
                        fill_uid=extra_in_db[0],
                        needs_reconciliation=True,
                        diagnostic=(
                            f"Fill(s) présent(s) dans exchange_processed_fills pour '{uid}' mais absent(s) "
                            f"du checkpoint : {extra_in_db}."
                        ),
                    ),
                    exists_in_orders_table=True,
                )
                continue

            # 4h. Filtrage terminaux vs actifs/quarantaine/PENDING_DATA et insertion dans le registre reconstruit
            # Un ordre terminal (ex. CANCELED) dont les fills sont encore incomplets (`PENDING_DATA`)
            # reste suivi activement jusqu'à réconciliation complète de ses fills tardifs.
            needs_active_tracking = (
                not machine.is_terminal
                or snap.last_reconciliation_status == ReconciliationStatus.PENDING_DATA
            )
            if include_terminal or needs_active_tracking:
                try:
                    registry._machines_by_uid[uid] = machine
                    registry._sync_identity_indexes(machine)
                    restored_uids.append(uid)
                except OkxOrderIdentityConflictError as exc:
                    registry._machines_by_uid.pop(uid, None)
                    _quarantine(
                        OrderRecoveryAnomaly(
                            anomaly_type=RecoveryAnomalyType.IDENTITY_COLLISION,
                            internal_uid=uid,
                            inst_id=inst_id,
                            ord_id=ord_id,
                            cl_ord_id=cl_ord_id,
                            fill_uid="",
                            needs_reconciliation=True,
                            diagnostic=str(exc),
                        ),
                        exists_in_orders_table=True,
                    )

        # 5. Marquer de façon non destructive `needs_reconciliation = 1` sur les ordres anormaux
        if mark_anomalies_in_db and uids_to_flag_in_db:
            conn.execute("BEGIN IMMEDIATE")
            try:
                for bad_uid in sorted(uids_to_flag_in_db):
                    conn.execute(
                        "UPDATE exchange_orders_lifecycle SET needs_reconciliation = 1 WHERE internal_uid = ?",
                        (bad_uid,),
                    )
                conn.execute("COMMIT")
            except Exception:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise

        return LifecycleRecoveryReport(
            registry=registry,
            restored_order_uids=tuple(restored_uids),
            quarantined_order_uids=tuple(quarantined_uids),
            restored_fill_uids=tuple(sorted(valid_fills_by_uid.keys())),
            anomalies=tuple(anomalies),
        )

    async def restore_state(
        self,
        *,
        instruments_by_id: Mapping[str, OkxSwapInstrument],
        include_terminal: bool = False,
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        mark_anomalies_in_db: bool = True,
    ) -> LifecycleRecoveryReport:
        """
        Restaure de façon déterministe le registre de cycle de vie, l'agrégateur de fills,
        les index d'identité (`ord_id` et `cl_ord_id`) et vérifie la cohérence croisée des 3 tables.
        Par défaut (`include_terminal=False`), charge les ordres non terminaux (y compris `INCONSISTENT`)
        tout en préchargeant l'intégralité des fills déjà traités dans l'agrégateur de déduplication.
        """
        mode_str, ex_str = _validate_mode_and_exchange(trading_mode, exchange)
        async with self._db_lock:
            return await self._run_db(
                lambda: self._restore_state_sync(
                    instruments_by_id=instruments_by_id,
                    include_terminal=include_terminal,
                    trading_mode=mode_str,
                    exchange=ex_str,
                    mark_anomalies_in_db=mark_anomalies_in_db,
                )
            )
