"""
paper/sqlite_repository.py

Repository SQLite WAL persistant pour le Paper Trading (Lot E2).
- Indépendant de Supabase et de la persistance Advanced Market Data (D1.5/D1.6).
- Exécution SQLite sérialisée sur un ThreadPoolExecutor(max_workers=1) hors boucle asyncio.
- Stockage exact des Decimal en TEXT et des datetime UTC en ISO-8601 TEXT.
- Restauration idempotente avec vérification stricte des invariants (quarantaine si incohérence).
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, TypeVar

from strategy.models import TradeSide

from .models import (
    ExitReason,
    VirtualBalance,
    VirtualOrder,
    VirtualOrderStatus,
    VirtualPosition,
    VirtualPositionStatus,
)

_T = TypeVar("_T")

logger = logging.getLogger(__name__)


class PaperPersistenceCorruptionError(RuntimeError):
    """Levée au redémarrage si l'état SQLite Paper viole un invariant comptable ou relationnel."""


def _dt_to_iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.isoformat()


def _iso_to_dt(raw: str | None) -> datetime | None:
    if not raw:
        return None
    dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _dec_to_str(val: Decimal | None) -> str | None:
    if val is None:
        return None
    return str(val)


def _str_to_dec(raw: str | None) -> Decimal | None:
    if raw is None:
        return None
    return Decimal(raw)


def _trade_result_label(net_pnl: Decimal) -> str:
    if net_pnl > Decimal("0"):
        return "WIN"
    if net_pnl < Decimal("0"):
        return "LOSS"
    return "BREAKEVEN"


class SqlitePaperRepository:
    """
    Repository SQLite WAL pour PaperExecutionEngine.
    Maintient un miroir en mémoire synchronisé transactionnellement avec SQLite.
    """

    SCHEMA_VERSION = "4"

    def __init__(
        self,
        *,
        balance: VirtualBalance,
        sqlite_path: str = "data/paper_trading.db",
        busy_timeout_ms: int = 5000,
    ) -> None:
        self._initial_balance = balance
        self._balance = balance
        self._slot_balances: dict[str, VirtualBalance] = {}
        self._sqlite_path = sqlite_path
        self._busy_timeout_ms = max(500, int(busy_timeout_ms))

        self._orders: dict[str, VirtualOrder] = {}
        self._orders_by_key: dict[str, str] = {}
        self._positions: dict[str, VirtualPosition] = {}

        self._conn: sqlite3.Connection | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._db_lock = asyncio.Lock()
        self._quarantined: bool = False
        self._quarantine_reason: str | None = None

    @property
    def is_open(self) -> bool:
        return self._conn is not None

    @property
    def is_quarantined(self) -> bool:
        return self._quarantined

    @property
    def quarantine_reason(self) -> str | None:
        return self._quarantine_reason

    def _require_not_quarantined(self) -> None:
        if self._quarantined:
            raise PaperPersistenceCorruptionError(
                f"Compte Paper bloqué en quarantaine : {self._quarantine_reason}"
            )

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("SqlitePaperRepository n'est pas initialisé.")
        return self._conn

    async def _run_db(self, fn: Callable[..., _T], *args: Any) -> _T:
        if self._executor is None:
            raise RuntimeError("SqlitePaperRepository executor non initialisé.")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    # ==========================================================
    # Initialisation, Schéma & Restauration avec Invariants
    # ==========================================================

    @staticmethod
    def _create_schema(conn: sqlite3.Connection) -> None:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS paper_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS paper_balances (
                account_id TEXT PRIMARY KEY,
                initial_balance TEXT NOT NULL,
                reserved_margin TEXT NOT NULL,
                realized_pnl TEXT NOT NULL,
                fees TEXT NOT NULL,
                version INTEGER NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS paper_orders (
                id TEXT PRIMARY KEY,
                idempotency_key TEXT NOT NULL UNIQUE,
                slot_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                requested_price TEXT NOT NULL,
                quantity TEXT NOT NULL,
                leverage INTEGER NOT NULL,
                reserved_margin TEXT NOT NULL,
                source_candle_time INTEGER NOT NULL,
                stop_loss TEXT NOT NULL,
                take_profit TEXT NOT NULL,
                strategy TEXT NOT NULL,
                exchange TEXT NOT NULL,
                market_type TEXT NOT NULL,
                risk_reward TEXT NULL,
                signal_id TEXT NULL,
                order_type TEXT NOT NULL,
                filled_price TEXT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL,
                filled_at TEXT NULL,
                cancelled_at TEXT NULL,
                expires_at TEXT NULL,
                last_processed_candle_time INTEGER NULL,
                tp_sl_policy_json TEXT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_paper_orders_status_symbol
                ON paper_orders (status, symbol);
            CREATE INDEX IF NOT EXISTS idx_paper_orders_slot_status
                ON paper_orders (slot_id, status);

            CREATE TABLE IF NOT EXISTS paper_positions (
                id TEXT PRIMARY KEY,
                trade_id TEXT NOT NULL UNIQUE,
                order_id TEXT NOT NULL UNIQUE REFERENCES paper_orders(id),
                slot_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                entry_price TEXT NOT NULL,
                quantity TEXT NOT NULL,
                leverage INTEGER NOT NULL,
                margin TEXT NOT NULL,
                initial_stop_loss TEXT NOT NULL,
                stop_loss TEXT NOT NULL,
                take_profit TEXT NOT NULL,
                entry_fee TEXT NOT NULL,
                exit_fee TEXT NOT NULL,
                fees TEXT NOT NULL,
                opening_candle_time INTEGER NOT NULL,
                strategy TEXT NOT NULL,
                exchange TEXT NOT NULL,
                market_type TEXT NOT NULL,
                risk_reward TEXT NULL,
                opened_at TEXT NOT NULL,
                closed_at TEXT NULL,
                exit_price TEXT NULL,
                exit_reason TEXT NULL,
                gross_pnl TEXT NULL,
                realized_pnl TEXT NULL,
                status TEXT NOT NULL,
                last_processed_candle_time INTEGER NULL,
                initial_take_profit TEXT NULL,
                is_be_reached INTEGER NOT NULL DEFAULT 0,
                last_swing_sl TEXT NULL,
                tp_sl_policy_json TEXT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_paper_positions_status_symbol
                ON paper_positions (status, symbol);
            CREATE INDEX IF NOT EXISTS idx_paper_positions_slot_status
                ON paper_positions (slot_id, status);

            CREATE TABLE IF NOT EXISTS paper_trade_journal (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                trade_id TEXT NOT NULL UNIQUE,
                slot_id TEXT NOT NULL,
                strategy TEXT NOT NULL,
                exchange TEXT NOT NULL,
                market_type TEXT NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                entry_price TEXT NOT NULL,
                exit_price TEXT NOT NULL,
                quantity TEXT NOT NULL,
                initial_stop_loss TEXT NOT NULL,
                final_stop_loss TEXT NOT NULL,
                take_profit TEXT NOT NULL,
                entry_fee TEXT NOT NULL,
                exit_fee TEXT NOT NULL,
                total_fees TEXT NOT NULL,
                gross_pnl TEXT NOT NULL,
                net_pnl TEXT NOT NULL,
                risk_reward TEXT NULL,
                leverage INTEGER NULL,
                opened_at TEXT NOT NULL,
                closed_at TEXT NOT NULL,
                trade_duration_sec REAL NOT NULL,
                exit_reason TEXT NOT NULL,
                result TEXT NOT NULL,
                synced_to_supabase INTEGER NOT NULL DEFAULT 0,
                synced_at TEXT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_paper_journal_slot_closed
                ON paper_trade_journal (slot_id, closed_at DESC);
            CREATE INDEX IF NOT EXISTS idx_paper_journal_symbol_closed
                ON paper_trade_journal (symbol, closed_at DESC);
            """
        )
        conn.commit()

    @staticmethod
    def _migrate_schema(conn: sqlite3.Connection) -> None:
        """
        Migration transactionnelle, idempotente et non destructive v1 -> v2 -> v3 :
        - v1 -> v2 : ajout de `leverage` dans `paper_trade_journal` + backfill depuis `paper_positions`.
        - v2 -> v3 : ajout de `synced_to_supabase INTEGER NOT NULL DEFAULT 0`, `synced_at TEXT NULL`,
          et index `idx_paper_journal_unsynced (synced_to_supabase, id ASC)`.
        """
        cols = {
            str(row[1])
            for row in conn.execute("PRAGMA table_info(paper_trade_journal);").fetchall()
        }
        needs_leverage = "leverage" not in cols
        needs_synced_flag = "synced_to_supabase" not in cols
        needs_synced_at = "synced_at" not in cols

        order_cols = {
            str(row[1])
            for row in conn.execute("PRAGMA table_info(paper_orders);").fetchall()
        }
        pos_cols = {
            str(row[1])
            for row in conn.execute("PRAGMA table_info(paper_positions);").fetchall()
        }
        needs_order_policy = "tp_sl_policy_json" not in order_cols
        needs_pos_initial_tp = "initial_take_profit" not in pos_cols
        needs_pos_be = "is_be_reached" not in pos_cols
        needs_pos_last_swing = "last_swing_sl" not in pos_cols
        needs_pos_policy = "tp_sl_policy_json" not in pos_cols

        try:
            conn.execute("BEGIN")
            if needs_leverage:
                conn.execute("ALTER TABLE paper_trade_journal ADD COLUMN leverage INTEGER NULL;")
                conn.execute(
                    """
                    UPDATE paper_trade_journal
                    SET leverage = (
                        SELECT p.leverage
                        FROM paper_positions p
                        WHERE p.trade_id = paper_trade_journal.trade_id
                    )
                    WHERE leverage IS NULL
                      AND EXISTS (
                        SELECT 1
                        FROM paper_positions p
                        WHERE p.trade_id = paper_trade_journal.trade_id
                    );
                    """
                )
            if needs_synced_flag:
                conn.execute(
                    "ALTER TABLE paper_trade_journal ADD COLUMN synced_to_supabase INTEGER NOT NULL DEFAULT 0;"
                )
            if needs_synced_at:
                conn.execute(
                    "ALTER TABLE paper_trade_journal ADD COLUMN synced_at TEXT NULL;"
                )
            if needs_order_policy:
                conn.execute(
                    "ALTER TABLE paper_orders ADD COLUMN tp_sl_policy_json TEXT NULL;"
                )
            if needs_pos_initial_tp:
                conn.execute(
                    "ALTER TABLE paper_positions ADD COLUMN initial_take_profit TEXT NULL;"
                )
            if needs_pos_be:
                conn.execute(
                    "ALTER TABLE paper_positions ADD COLUMN is_be_reached INTEGER NOT NULL DEFAULT 0;"
                )
            if needs_pos_last_swing:
                conn.execute(
                    "ALTER TABLE paper_positions ADD COLUMN last_swing_sl TEXT NULL;"
                )
            if needs_pos_policy:
                conn.execute(
                    "ALTER TABLE paper_positions ADD COLUMN tp_sl_policy_json TEXT NULL;"
                )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_paper_journal_unsynced
                    ON paper_trade_journal (synced_to_supabase, id ASC);
                """
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    def _initialize_and_restore_sync(self) -> None:
        if self._conn is not None:
            return
        if self._sqlite_path != ":memory:":
            Path(self._sqlite_path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(self._sqlite_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        mode_row = conn.execute("PRAGMA journal_mode=WAL;").fetchone()
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute(f"PRAGMA busy_timeout={self._busy_timeout_ms};")
        self._create_schema(conn)
        self._migrate_schema(conn)
        self._conn = conn
        mode = str(mode_row[0]).lower() if mode_row else "unknown"
        logger.info("SqlitePaperRepository initialisé (mode=%s, path=%s).", mode, self._sqlite_path)

        now_iso = _dt_to_iso(datetime.now(timezone.utc))
        conn.execute(
            "INSERT OR REPLACE INTO paper_meta (key, value, updated_at) VALUES (?, ?, ?)",
            ("schema_version", self.SCHEMA_VERSION, now_iso),
        )
        conn.commit()


        # Chargement ou création atomique du solde
        acc_id = self._initial_balance.account_id
        bal_row = conn.execute(
            "SELECT * FROM paper_balances WHERE account_id = ?",
            (acc_id,),
        ).fetchone()

        if bal_row is None:
            conn.execute(
                """
                INSERT INTO paper_balances (
                    account_id, initial_balance, reserved_margin, realized_pnl, fees, version, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    acc_id,
                    str(self._initial_balance.initial_balance),
                    str(self._initial_balance.reserved_margin),
                    str(self._initial_balance.realized_pnl),
                    str(self._initial_balance.fees),
                    int(self._initial_balance.version),
                    _dt_to_iso(self._initial_balance.updated_at),
                ),
            )
            conn.commit()

            loaded_balance = self._initial_balance
        else:
            loaded_balance = VirtualBalance(
                account_id=str(bal_row["account_id"]),
                initial_balance=Decimal(str(bal_row["initial_balance"])),
                reserved_margin=Decimal(str(bal_row["reserved_margin"])),
                realized_pnl=Decimal(str(bal_row["realized_pnl"])),
                fees=Decimal(str(bal_row["fees"])),
                version=int(bal_row["version"]),
                updated_at=_iso_to_dt(bal_row["updated_at"]) or datetime.now(timezone.utc),
            )

        # Chargement des ordres
        loaded_orders: dict[str, VirtualOrder] = {}
        loaded_orders_by_key: dict[str, str] = {}
        for row in conn.execute("SELECT * FROM paper_orders").fetchall():
            order = VirtualOrder(
                id=str(row["id"]),
                idempotency_key=str(row["idempotency_key"]),
                slot_id=str(row["slot_id"]),
                symbol=str(row["symbol"]),
                side=TradeSide(str(row["side"])),
                requested_price=Decimal(str(row["requested_price"])),
                quantity=Decimal(str(row["quantity"])),
                leverage=int(row["leverage"]),
                reserved_margin=Decimal(str(row["reserved_margin"])),
                source_candle_time=int(row["source_candle_time"]),
                stop_loss=Decimal(str(row["stop_loss"])),
                take_profit=Decimal(str(row["take_profit"])),
                strategy=str(row["strategy"]),
                exchange=str(row["exchange"]),
                market_type=str(row["market_type"]),
                risk_reward=_str_to_dec(row["risk_reward"]),
                signal_id=row["signal_id"],
                order_type=str(row["order_type"]),
                filled_price=_str_to_dec(row["filled_price"]),
                status=VirtualOrderStatus(str(row["status"])),
                created_at=_iso_to_dt(row["created_at"]) or datetime.now(timezone.utc),
                filled_at=_iso_to_dt(row["filled_at"]),
                cancelled_at=_iso_to_dt(row["cancelled_at"]),
                expires_at=_iso_to_dt(row["expires_at"]),
                last_processed_candle_time=row["last_processed_candle_time"],
                tp_sl_policy_json=(
                    row["tp_sl_policy_json"] if "tp_sl_policy_json" in row.keys() else None
                ),
            )
            loaded_orders[order.id] = order
            loaded_orders_by_key[order.idempotency_key] = order.id

        # Chargement des positions
        loaded_positions: dict[str, VirtualPosition] = {}
        for row in conn.execute("SELECT * FROM paper_positions").fetchall():
            pos = VirtualPosition(
                id=str(row["id"]),
                trade_id=str(row["trade_id"]),
                order_id=str(row["order_id"]),
                slot_id=str(row["slot_id"]),
                symbol=str(row["symbol"]),
                side=TradeSide(str(row["side"])),
                entry_price=Decimal(str(row["entry_price"])),
                quantity=Decimal(str(row["quantity"])),
                leverage=int(row["leverage"]),
                margin=Decimal(str(row["margin"])),
                initial_stop_loss=Decimal(str(row["initial_stop_loss"])),
                stop_loss=Decimal(str(row["stop_loss"])),
                take_profit=Decimal(str(row["take_profit"])),
                entry_fee=Decimal(str(row["entry_fee"])),
                exit_fee=Decimal(str(row["exit_fee"])),
                fees=Decimal(str(row["fees"])),
                opening_candle_time=int(row["opening_candle_time"]),
                strategy=str(row["strategy"]),
                exchange=str(row["exchange"]),
                market_type=str(row["market_type"]),
                risk_reward=_str_to_dec(row["risk_reward"]),
                opened_at=_iso_to_dt(row["opened_at"]) or datetime.now(timezone.utc),
                closed_at=_iso_to_dt(row["closed_at"]),
                exit_price=_str_to_dec(row["exit_price"]),
                exit_reason=ExitReason(str(row["exit_reason"])) if row["exit_reason"] else None,
                gross_pnl=_str_to_dec(row["gross_pnl"]),
                realized_pnl=_str_to_dec(row["realized_pnl"]),
                status=VirtualPositionStatus(str(row["status"])),
                last_processed_candle_time=row["last_processed_candle_time"],
                initial_take_profit=(
                    _str_to_dec(row["initial_take_profit"])
                    if "initial_take_profit" in row.keys()
                    else None
                ),
                is_be_reached=(
                    bool(row["is_be_reached"])
                    if "is_be_reached" in row.keys()
                    else False
                ),
                last_swing_sl=(
                    _str_to_dec(row["last_swing_sl"])
                    if "last_swing_sl" in row.keys()
                    else None
                ),
                tp_sl_policy_json=(
                    row["tp_sl_policy_json"]
                    if "tp_sl_policy_json" in row.keys()
                    else None
                ),
            )
            loaded_positions[pos.id] = pos

        # Chargement des comptes isolés par slot (paper:<slot_id>) sans toucher à paper-main
        loaded_slot_balances: dict[str, VirtualBalance] = {}
        for row in conn.execute("SELECT * FROM paper_balances WHERE account_id LIKE 'paper:%'").fetchall():
            acc = str(row["account_id"])
            sid = acc.split("paper:", 1)[1]
            if not sid:
                continue
            loaded_slot_balances[sid] = VirtualBalance(
                account_id=acc,
                initial_balance=Decimal(str(row["initial_balance"])),
                reserved_margin=Decimal(str(row["reserved_margin"])),
                realized_pnl=Decimal(str(row["realized_pnl"])),
                fees=Decimal(str(row["fees"])),
                version=int(row["version"]),
                updated_at=_iso_to_dt(row["updated_at"]) or datetime.now(timezone.utc),
            )

        # Vérification stricte des invariants (règle absolue Lot E2)
        self._verify_restored_invariants(loaded_balance, loaded_orders, loaded_positions, loaded_slot_balances)

        self._balance = loaded_balance
        self._slot_balances = loaded_slot_balances
        self._orders = loaded_orders
        self._orders_by_key = loaded_orders_by_key
        self._positions = loaded_positions

    def _verify_restored_invariants(
        self,
        balance: VirtualBalance,
        orders: dict[str, VirtualOrder],
        positions: dict[str, VirtualPosition],
        slot_balances: dict[str, VirtualBalance] | None = None,
    ) -> None:
        slot_bals = slot_balances or {}
        pos_by_order_id = {p.order_id: p for p in positions.values()}

        # 1. Toute position OPEN doit correspondre à un ordre FILLED
        for pos in positions.values():
            ord_ref = orders.get(pos.order_id)
            if ord_ref is None:
                self._trip_quarantine(
                    f"Position orpheline sans ordre associé : position_id={pos.id}, order_id={pos.order_id}"
                )
            if pos.status == VirtualPositionStatus.OPEN and ord_ref.status != VirtualOrderStatus.FILLED:
                self._trip_quarantine(
                    f"Position OPEN avec ordre non FILLED : position_id={pos.id}, order_id={ord_ref.id}, order_status={ord_ref.status.value}"
                )
            if pos.status == VirtualPositionStatus.CLOSED and (
                pos.exit_price is None or pos.realized_pnl is None or pos.closed_at is None
            ):
                self._trip_quarantine(
                    f"Position CLOSED incomplète : position_id={pos.id}, exit_price={pos.exit_price}, realized_pnl={pos.realized_pnl}"
                )

        # 2. Aucun ordre FILLED ne doit être dépourvu de position correspondante
        for order in orders.values():
            if order.status == VirtualOrderStatus.FILLED and order.id not in pos_by_order_id:
                self._trip_quarantine(
                    f"Ordre FILLED sans VirtualPosition : order_id={order.id}, symbol={order.symbol}"
                )

        # 3. Cohérence exacte de la marge réservée (par slot isolé & global pour paper-main)
        for sid, sbal in slot_bals.items():
            expected_slot_margin = sum(
                (
                    p.margin
                    for p in positions.values()
                    if p.status == VirtualPositionStatus.OPEN and p.slot_id == sid
                ),
                Decimal("0"),
            )
            if sbal.reserved_margin != expected_slot_margin:
                self._trip_quarantine(
                    f"Incohérence marge réservée slot '{sid}' : {sbal.reserved_margin} != {expected_slot_margin}"
                )
            expected_slot_equity = sbal.initial_balance + sbal.realized_pnl - sbal.fees
            if sbal.equity != expected_slot_equity:
                self._trip_quarantine(
                    f"Incohérence equity slot '{sid}' : {sbal.equity} != {expected_slot_equity}"
                )
            if sbal.available_balance is None or sbal.available_balance < Decimal("0"):
                self._trip_quarantine(
                    f"Solde disponible négatif slot '{sid}' : {sbal.available_balance}"
                )

        expected_margin = sum(
            (
                p.margin
                for p in positions.values()
                if p.status == VirtualPositionStatus.OPEN and p.slot_id not in slot_bals
            ),
            Decimal("0"),
        )
        if balance.reserved_margin != expected_margin:
            self._trip_quarantine(
                f"Incohérence marge réservée : balance.reserved_margin={balance.reserved_margin} != sum(open_positions.margin)={expected_margin}"
            )

        # 4. Équation comptable equity / available_balance
        expected_equity = balance.initial_balance + balance.realized_pnl - balance.fees
        if balance.equity != expected_equity:
            self._trip_quarantine(
                f"Incohérence equity : balance.equity={balance.equity} != expected={expected_equity}"
            )
        if balance.available_balance is None or balance.available_balance < Decimal("0"):
            self._trip_quarantine(
                f"Solde disponible négatif ou nul incohérent : available_balance={balance.available_balance}"
            )

    def _trip_quarantine(self, reason: str) -> None:
        self._quarantined = True
        self._quarantine_reason = reason
        logger.critical("QUARANTAINE PAPER PERSISTENCE (Lot E2) : %s", reason)
        raise PaperPersistenceCorruptionError(reason)

    async def initialize(self) -> None:
        async with self._db_lock:
            if self._conn is not None:
                return
            if self._executor is None:
                self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="paper-sqlite")
            await self._run_db(self._initialize_and_restore_sync)

    def _close_sync(self) -> None:
        if self._conn is not None:
            try:
                self._conn.commit()
                self._conn.close()
            finally:
                self._conn = None

    async def close(self) -> None:
        async with self._db_lock:
            if self._executor is not None:
                try:
                    await self._run_db(self._close_sync)
                finally:
                    self._executor.shutdown(wait=True)
                    self._executor = None
                logger.info("SqlitePaperRepository fermé proprement.")
            elif self._conn is not None:
                self._close_sync()

    # ==========================================================
    # Interface compatible InMemoryPaperRepository (lectures O(1))
    # ==========================================================

    def _configure_slot_balance_sync(self, slot_id: str, initial_balance: Decimal) -> VirtualBalance:
        conn = self._require_conn()
        account_id = f"paper:{slot_id}"
        row = conn.execute(
            "SELECT * FROM paper_balances WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        if row is not None:
            return VirtualBalance(
                account_id=account_id,
                initial_balance=Decimal(str(row["initial_balance"])),
                reserved_margin=Decimal(str(row["reserved_margin"])),
                realized_pnl=Decimal(str(row["realized_pnl"])),
                fees=Decimal(str(row["fees"])),
                version=int(row["version"]),
                updated_at=_iso_to_dt(row["updated_at"]) or datetime.now(timezone.utc),
            )
        bal = VirtualBalance(initial_balance=initial_balance, account_id=account_id)
        try:
            conn.execute("BEGIN")
            conn.execute(
                """
                INSERT INTO paper_balances (
                    account_id, initial_balance, reserved_margin, realized_pnl, fees, version, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    bal.account_id,
                    str(bal.initial_balance),
                    str(bal.reserved_margin),
                    str(bal.realized_pnl),
                    str(bal.fees),
                    int(bal.version),
                    _dt_to_iso(bal.updated_at),
                ),
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return bal

    async def configure_slot_balance_async(self, slot_id: str, initial_balance: Decimal | float | str) -> VirtualBalance:
        """Crée un compte virtuel isolé `paper:<slot_id>` dans SQLite sans toucher à `paper-main`."""
        self._require_not_quarantined()
        if slot_id in self._slot_balances:
            return self._slot_balances[slot_id]
        init_dec = Decimal(str(initial_balance))
        if init_dec <= Decimal("0"):
            raise ValueError("Le capital initial du slot Paper doit être strictement positif.")
        await self.initialize()
        async with self._db_lock:
            bal = await self._run_db(self._configure_slot_balance_sync, slot_id, init_dec)
        self._slot_balances[slot_id] = bal
        return bal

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
            if order.status == VirtualOrderStatus.PENDING and (symbol is None or order.symbol == symbol)
        ]

    def open_positions(self, symbol: str | None = None) -> list[VirtualPosition]:
        return [
            position for position in self._positions.values()
            if position.status == VirtualPositionStatus.OPEN and (symbol is None or position.symbol == symbol)
        ]

    def closed_positions(self, slot_id: str | None = None) -> list[VirtualPosition]:
        return [
            position for position in self._positions.values()
            if position.status == VirtualPositionStatus.CLOSED
            and (slot_id is None or position.slot_id == slot_id)
        ]

    def add_position(self, position: VirtualPosition) -> None:
        self._positions[position.id] = position

    def count_open_positions_for_slot(self, slot_id: str) -> int:
        return sum(
            1 for position in self._positions.values()
            if position.slot_id == slot_id and position.status == VirtualPositionStatus.OPEN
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
            pos.slot_id == slot_id and pos.symbol == sym and pos.status == VirtualPositionStatus.OPEN
            for pos in self._positions.values()
        ):
            return True
        return any(
            order.slot_id == slot_id
            and order.symbol == sym
            and order.status == VirtualOrderStatus.PENDING
            and (idempotency_key is None or order.idempotency_key != idempotency_key)
            for order in self._orders.values()
        )

    def recover(self) -> tuple[VirtualBalance, list[VirtualOrder], list[VirtualPosition]]:
        return self._balance, self.pending_orders(), self.open_positions()

    # ==========================================================
    # Transactions atomiques SQLite WAL (hors boucle asyncio)
    # ==========================================================

    def _insert_order_sync(self, order: VirtualOrder) -> bool:
        conn = self._require_conn()
        try:
            conn.execute("BEGIN")
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO paper_orders (
                    id, idempotency_key, slot_id, symbol, side, requested_price,
                    quantity, leverage, reserved_margin, source_candle_time,
                    stop_loss, take_profit, strategy, exchange, market_type,
                    risk_reward, signal_id, order_type, filled_price, status,
                    created_at, filled_at, cancelled_at, expires_at, last_processed_candle_time,
                    tp_sl_policy_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    order.id,
                    order.idempotency_key,
                    order.slot_id,
                    order.symbol,
                    order.side.value,
                    str(order.requested_price),
                    str(order.quantity),
                    int(order.leverage),
                    str(order.reserved_margin),
                    int(order.source_candle_time),
                    str(order.stop_loss),
                    str(order.take_profit),
                    order.strategy,
                    order.exchange,
                    order.market_type,
                    _dec_to_str(order.risk_reward),
                    order.signal_id,
                    order.order_type,
                    _dec_to_str(order.filled_price),
                    order.status.value,
                    _dt_to_iso(order.created_at),
                    _dt_to_iso(order.filled_at),
                    _dt_to_iso(order.cancelled_at),
                    _dt_to_iso(order.expires_at),
                    order.last_processed_candle_time,
                    order.tp_sl_policy_json,
                ),
            )
            conn.commit()
            return cur.rowcount > 0
        except Exception:
            conn.rollback()
            raise

    async def create_order_if_absent_async(self, order: VirtualOrder) -> tuple[VirtualOrder, bool]:
        self._require_not_quarantined()
        existing_id = self._orders_by_key.get(order.idempotency_key)
        if existing_id is not None:
            return self._orders[existing_id], False

        async with self._db_lock:
            inserted = await self._run_db(self._insert_order_sync, order)
        if inserted:
            self._orders[order.id] = order
            self._orders_by_key[order.idempotency_key] = order.id
            return order, True
        existing_id = self._orders_by_key.get(order.idempotency_key)
        if existing_id is not None:
            return self._orders[existing_id], False
        return order, False

    def _commit_fill_order_sync(
        self,
        order: VirtualOrder,
        position: VirtualPosition,
        balance: VirtualBalance,
    ) -> None:
        conn = self._require_conn()
        try:
            conn.execute("BEGIN")
            conn.execute(
                """
                UPDATE paper_orders
                SET status = ?, filled_price = ?, filled_at = ?, last_processed_candle_time = ?
                WHERE id = ?
                """,
                (
                    order.status.value,
                    _dec_to_str(order.filled_price),
                    _dt_to_iso(order.filled_at),
                    order.last_processed_candle_time,
                    order.id,
                ),
            )
            conn.execute(
                """
                INSERT INTO paper_positions (
                    id, trade_id, order_id, slot_id, symbol, side, entry_price,
                    quantity, leverage, margin, initial_stop_loss, stop_loss, take_profit,
                    entry_fee, exit_fee, fees, opening_candle_time, strategy, exchange,
                    market_type, risk_reward, opened_at, closed_at, exit_price,
                    exit_reason, gross_pnl, realized_pnl, status, last_processed_candle_time,
                    initial_take_profit, is_be_reached, last_swing_sl, tp_sl_policy_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    position.id,
                    position.trade_id,
                    position.order_id,
                    position.slot_id,
                    position.symbol,
                    position.side.value,
                    str(position.entry_price),
                    str(position.quantity),
                    int(position.leverage),
                    str(position.margin),
                    str(position.initial_stop_loss),
                    str(position.stop_loss),
                    str(position.take_profit),
                    str(position.entry_fee),
                    str(position.exit_fee),
                    str(position.fees),
                    int(position.opening_candle_time),
                    position.strategy,
                    position.exchange,
                    position.market_type,
                    _dec_to_str(position.risk_reward),
                    _dt_to_iso(position.opened_at),
                    _dt_to_iso(position.closed_at),
                    _dec_to_str(position.exit_price),
                    position.exit_reason.value if position.exit_reason else None,
                    _dec_to_str(position.gross_pnl),
                    _dec_to_str(position.realized_pnl),
                    position.status.value,
                    position.last_processed_candle_time,
                    _dec_to_str(
                        position.initial_take_profit
                        if position.initial_take_profit is not None
                        else position.take_profit
                    ),
                    1 if position.is_be_reached else 0,
                    _dec_to_str(position.last_swing_sl),
                    position.tp_sl_policy_json,
                ),
            )
            conn.execute(
                """
                UPDATE paper_balances
                SET reserved_margin = ?, realized_pnl = ?, fees = ?, version = ?, updated_at = ?
                WHERE account_id = ?
                """,
                (
                    str(balance.reserved_margin),
                    str(balance.realized_pnl),
                    str(balance.fees),
                    int(balance.version),
                    _dt_to_iso(balance.updated_at),
                    balance.account_id,
                ),
            )
            conn.commit()

        except Exception:
            conn.rollback()
            raise

    async def commit_fill_order_async(
        self,
        *,
        order: VirtualOrder,
        position: VirtualPosition,
        balance: VirtualBalance,
    ) -> None:
        self._require_not_quarantined()
        async with self._db_lock:
            await self._run_db(self._commit_fill_order_sync, order, position, balance)
        self._positions[position.id] = position

    def _commit_close_position_sync(
        self,
        position: VirtualPosition,
        balance: VirtualBalance,
    ) -> None:
        conn = self._require_conn()
        duration_sec = 0.0
        if position.closed_at is not None and position.opened_at is not None:
            duration_sec = max(0.0, (position.closed_at - position.opened_at).total_seconds())
        net_pnl = position.realized_pnl if position.realized_pnl is not None else Decimal("0")
        gross_pnl = position.gross_pnl if position.gross_pnl is not None else Decimal("0")
        result_label = _trade_result_label(net_pnl)

        try:
            conn.execute("BEGIN")
            conn.execute(
                """
                UPDATE paper_positions
                SET status = ?, closed_at = ?, exit_price = ?, exit_reason = ?,
                    gross_pnl = ?, realized_pnl = ?, exit_fee = ?, fees = ?,
                    stop_loss = ?, take_profit = ?, is_be_reached = ?, last_swing_sl = ?,
                    last_processed_candle_time = ?
                WHERE id = ?
                """,
                (
                    position.status.value,
                    _dt_to_iso(position.closed_at),
                    _dec_to_str(position.exit_price),
                    position.exit_reason.value if position.exit_reason else None,
                    str(gross_pnl),
                    str(net_pnl),
                    str(position.exit_fee),
                    str(position.fees),
                    str(position.stop_loss),
                    str(position.take_profit),
                    1 if position.is_be_reached else 0,
                    _dec_to_str(position.last_swing_sl),
                    position.last_processed_candle_time,
                    position.id,
                ),
            )
            conn.execute(
                """
                UPDATE paper_balances
                SET reserved_margin = ?, realized_pnl = ?, fees = ?, version = ?, updated_at = ?
                WHERE account_id = ?
                """,
                (
                    str(balance.reserved_margin),
                    str(balance.realized_pnl),
                    str(balance.fees),
                    int(balance.version),
                    _dt_to_iso(balance.updated_at),
                    balance.account_id,
                ),
            )
            conn.execute(
                """
                INSERT OR IGNORE INTO paper_trade_journal (
                    trade_id, slot_id, strategy, exchange, market_type, symbol, side,
                    entry_price, exit_price, quantity, initial_stop_loss, final_stop_loss,
                    take_profit, entry_fee, exit_fee, total_fees, gross_pnl, net_pnl,
                    risk_reward, leverage, opened_at, closed_at, trade_duration_sec, exit_reason, result
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    position.trade_id,
                    position.slot_id,
                    position.strategy,
                    position.exchange,
                    position.market_type,
                    position.symbol,
                    position.side.value,
                    str(position.entry_price),
                    str(position.exit_price),
                    str(position.quantity),
                    str(position.initial_stop_loss),
                    str(position.stop_loss),
                    str(position.take_profit),
                    str(position.entry_fee),
                    str(position.exit_fee),
                    str(position.fees),
                    str(gross_pnl),
                    str(net_pnl),
                    _dec_to_str(position.risk_reward),
                    int(position.leverage),
                    _dt_to_iso(position.opened_at),
                    _dt_to_iso(position.closed_at),
                    duration_sec,
                    position.exit_reason.value if position.exit_reason else ExitReason.SYSTEM.value,
                    result_label,
                ),
            )
            conn.commit()

        except Exception:
            conn.rollback()
            raise

    async def commit_close_position_async(
        self,
        *,
        position: VirtualPosition,
        balance: VirtualBalance,
    ) -> None:
        self._require_not_quarantined()
        async with self._db_lock:
            await self._run_db(self._commit_close_position_sync, position, balance)

    def _commit_candle_updates_sync(
        self,
        orders: list[VirtualOrder],
        positions: list[VirtualPosition],
    ) -> None:
        if not orders and not positions:
            return
        conn = self._require_conn()
        try:
            conn.execute("BEGIN")
            for order in orders:
                conn.execute(
                    """
                    UPDATE paper_orders
                    SET status = ?, last_processed_candle_time = ?
                    WHERE id = ?
                    """,
                    (
                        order.status.value,
                        order.last_processed_candle_time,
                        order.id,
                    ),
                )
            for pos in positions:
                conn.execute(
                    """
                    UPDATE paper_positions
                    SET stop_loss = ?, take_profit = ?, is_be_reached = ?,
                        last_swing_sl = ?, last_processed_candle_time = ?
                    WHERE id = ?
                    """,
                    (
                        str(pos.stop_loss),
                        str(pos.take_profit),
                        1 if pos.is_be_reached else 0,
                        _dec_to_str(pos.last_swing_sl),
                        pos.last_processed_candle_time,
                        pos.id,
                    ),
                )
            conn.commit()

        except Exception:
            conn.rollback()
            raise

    async def commit_candle_updates_async(
        self,
        *,
        orders: list[VirtualOrder],
        positions: list[VirtualPosition],
    ) -> None:
        self._require_not_quarantined()
        if not orders and not positions:
            return
        async with self._db_lock:
            await self._run_db(self._commit_candle_updates_sync, orders, positions)

    # ==========================================================
    # Consultation du journal (lecture seule)
    # ==========================================================

    def _query_trade_journal_sync(
        self,
        slot_id: str | None,
        symbol: str | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        conn = self._require_conn()
        clauses: list[str] = []
        params: list[Any] = []
        if slot_id is not None:
            clauses.append("slot_id = ?")
            params.append(slot_id)
        if symbol is not None:
            clauses.append("symbol = ?")
            params.append(symbol.upper())
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(int(limit))
        rows = conn.execute(
            f"SELECT * FROM paper_trade_journal {where_sql} ORDER BY id DESC LIMIT ?",
            params,
        ).fetchall()
        return [dict(r) for r in rows]

    async def query_trade_journal(
        self,
        *,
        slot_id: str | None = None,
        symbol: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        async with self._db_lock:
            return await self._run_db(self._query_trade_journal_sync, slot_id, symbol, limit)

    # ==========================================================
    # Synchronisation vers Supabase trade_journal (Lot E5-B.2.2)
    # ==========================================================

    def _fetch_unsynced_journal_entries_sync(self, limit: int) -> list[dict[str, Any]]:
        conn = self._require_conn()
        rows = conn.execute(
            """
            SELECT *
            FROM paper_trade_journal
            WHERE synced_to_supabase = 0
            ORDER BY id ASC
            LIMIT ?
            """,
            (max(1, int(limit)),),
        ).fetchall()
        return [dict(r) for r in rows]

    async def fetch_unsynced_journal_entries(self, *, limit: int = 50) -> list[dict[str, Any]]:
        """Récupère les trades PAPER clôturés non encore synchronisés vers Supabase (FIFO id ASC)."""
        async with self._db_lock:
            return await self._run_db(self._fetch_unsynced_journal_entries_sync, limit)

    def _mark_journal_entries_synced_sync(
        self,
        journal_ids: list[int],
        synced_at_iso: str,
    ) -> int:
        if not journal_ids:
            return 0
        conn = self._require_conn()
        placeholders = ",".join("?" for _ in journal_ids)
        params: list[Any] = [synced_at_iso, *[int(jid) for jid in journal_ids]]
        try:
            conn.execute("BEGIN")
            cur = conn.execute(
                f"""
                UPDATE paper_trade_journal
                SET synced_to_supabase = 1,
                    synced_at = ?
                WHERE id IN ({placeholders})
                """,
                params,
            )
            conn.commit()
            return int(cur.rowcount)
        except Exception:
            conn.rollback()
            raise

    async def mark_journal_entries_synced(
        self,
        *,
        journal_ids: list[int],
        synced_at: datetime | str | None = None,
    ) -> int:
        """Marque atomiquement un lot d'entrées de journal PAPER comme synchronisées après confirmation distante."""
        if not journal_ids:
            return 0
        if isinstance(synced_at, datetime):
            synced_iso = _dt_to_iso(synced_at) or _dt_to_iso(datetime.now(timezone.utc))
        elif isinstance(synced_at, str) and synced_at.strip():
            synced_iso = synced_at.strip()
        else:
            synced_iso = _dt_to_iso(datetime.now(timezone.utc))
        assert synced_iso is not None
        async with self._db_lock:
            return await self._run_db(self._mark_journal_entries_synced_sync, list(journal_ids), synced_iso)

    def _count_unsynced_journal_entries_sync(self) -> int:
        conn = self._require_conn()
        row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM paper_trade_journal WHERE synced_to_supabase = 0"
        ).fetchone()
        return int(row["cnt"]) if row else 0

    async def count_unsynced_journal_entries(self) -> int:
        async with self._db_lock:
            return await self._run_db(self._count_unsynced_journal_entries_sync)
