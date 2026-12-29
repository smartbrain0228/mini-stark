"""
storage/sqlite_slot_configs.py

Repository SQLite WAL local et autonome pour les configurations de slots (Lot E3-A).
- Base dédiée (data/slot_configs.db), strictement séparée de data/paper_trading.db.
- Interface compatible avec storage/slot_configs.py (SlotConfigRepository).
- Exécution SQLite sérialisée sur ThreadPoolExecutor(max_workers=1) hors boucle asyncio.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, TypeVar

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import Strategy, get_strategy
from config.timeframe_profiles import (
    ID_TO_MONITOR_TIMEFRAME,
    MONITOR_TIMEFRAMES,
    TimeframeProfile,
    get_profile,
)
from core.models.slot import Slot
from core.models.slot_config import SlotConfig
from core.models.timeframe_roles import TimeframeRoleConfig

_T = TypeVar("_T")

logger = logging.getLogger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _resolve_slot_id(slot: Slot | str) -> str:
    return slot.slot_id if hasattr(slot, "slot_id") else str(slot)


class SqliteSlotConfigRepository:
    """
    Stockage SQLite WAL local des configurations de slots (SlotConfig).
    Compatible avec l'interface asynchrone de SlotConfigRepository.
    """

    SCHEMA_VERSION = "3"

    def __init__(
        self,
        *,
        sqlite_path: str = "data/slot_configs.db",
        busy_timeout_ms: int = 5000,
    ) -> None:
        self._sqlite_path = sqlite_path
        self._busy_timeout_ms = max(500, int(busy_timeout_ms))
        self._conn: sqlite3.Connection | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._db_lock = asyncio.Lock()

    @property
    def is_open(self) -> bool:
        return self._conn is not None

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("SqliteSlotConfigRepository n'est pas initialisé.")
        return self._conn

    async def _run_db(self, fn: Callable[..., _T], *args: Any) -> _T:
        if self._executor is None:
            raise RuntimeError("SqliteSlotConfigRepository executor non initialisé.")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    @staticmethod
    def _create_schema(conn: sqlite3.Connection) -> None:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS slot_config_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS slot_configs (
                slot_id TEXT PRIMARY KEY,
                asset_symbol TEXT NOT NULL,
                strategy_code TEXT NOT NULL,
                strategy_timeframe_profile_id INTEGER NULL,
                timeframe_roles_json TEXT NULL,
                execution_mode TEXT NOT NULL,
                capital_max TEXT NOT NULL,
                risk_type TEXT NOT NULL,
                risk_max TEXT NOT NULL,
                leverage_max INTEGER NOT NULL,
                max_positions INTEGER NOT NULL,
                max_trades INTEGER NULL,
                dynamic_stop_loss_enabled INTEGER NOT NULL,
                stop_loss_monitor_timeframe TEXT NULL,
                dynamic_take_profit_enabled INTEGER NOT NULL,
                take_profit_monitor_timeframe TEXT NULL,
                tp_sl_mode TEXT NOT NULL DEFAULT 'FIXED',
                break_even_enabled INTEGER NOT NULL DEFAULT 0,
                trailing_stop_enabled INTEGER NOT NULL DEFAULT 0,
                paper_initial_capital TEXT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        conn.commit()

    @staticmethod
    def _migrate_schema(conn: sqlite3.Connection) -> None:
        """
        Migration additive et idempotente v1 -> v2 :
        - tp_sl_mode ('FIXED' | 'DYNAMIC')
        - break_even_enabled (0 | 1)
        - trailing_stop_enabled (0 | 1)
        Backfill conservateur depuis dynamic_stop_loss_enabled / dynamic_take_profit_enabled.
        """
        cols = {
            str(row[1])
            for row in conn.execute("PRAGMA table_info(slot_configs);").fetchall()
        }
        needs_mode = "tp_sl_mode" not in cols
        needs_be = "break_even_enabled" not in cols
        needs_trail = "trailing_stop_enabled" not in cols
        needs_paper_cap = "paper_initial_capital" not in cols
        if not (needs_mode or needs_be or needs_trail or needs_paper_cap):
            return
        try:
            conn.execute("BEGIN")
            if needs_mode:
                conn.execute(
                    "ALTER TABLE slot_configs ADD COLUMN tp_sl_mode TEXT NOT NULL DEFAULT 'FIXED';"
                )
                conn.execute(
                    """
                    UPDATE slot_configs
                    SET tp_sl_mode = CASE
                        WHEN dynamic_stop_loss_enabled = 1 OR dynamic_take_profit_enabled = 1 THEN 'DYNAMIC'
                        ELSE 'FIXED'
                    END
                    """
                )
            if needs_be:
                conn.execute(
                    "ALTER TABLE slot_configs ADD COLUMN break_even_enabled INTEGER NOT NULL DEFAULT 0;"
                )
                conn.execute(
                    "UPDATE slot_configs SET break_even_enabled = dynamic_stop_loss_enabled;"
                )
            if needs_trail:
                conn.execute(
                    "ALTER TABLE slot_configs ADD COLUMN trailing_stop_enabled INTEGER NOT NULL DEFAULT 0;"
                )
                conn.execute(
                    "UPDATE slot_configs SET trailing_stop_enabled = dynamic_stop_loss_enabled;"
                )
            if needs_paper_cap:
                conn.execute(
                    "ALTER TABLE slot_configs ADD COLUMN paper_initial_capital TEXT NULL;"
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    def _initialize_sync(self) -> None:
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
        conn.execute(
            "INSERT OR REPLACE INTO slot_config_meta (key, value, updated_at) VALUES (?, ?, ?)",
            ("schema_version", self.SCHEMA_VERSION, _utc_now_iso()),
        )
        conn.commit()
        self._conn = conn
        mode = str(mode_row[0]).lower() if mode_row else "unknown"
        logger.info("SqliteSlotConfigRepository initialisé (mode=%s, path=%s).", mode, self._sqlite_path)

    async def initialize(self) -> None:
        async with self._db_lock:
            if self._conn is not None:
                return
            if self._executor is None:
                self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="slot-cfg-sqlite")
            await self._run_db(self._initialize_sync)

    def _ensure_initialized_sync(self) -> None:
        if self._conn is None:
            self._initialize_sync()

    async def _ensure_initialized(self) -> None:
        if self._conn is not None:
            return
        await self.initialize()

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
                logger.info("SqliteSlotConfigRepository fermé proprement.")
            elif self._conn is not None:
                self._close_sync()

    # ==========================================================
    # Sérialisation / Désérialisation fidèle de SlotConfig
    # ==========================================================

    @staticmethod
    def _to_row(slot_id: str, config: SlotConfig, now_iso: str) -> tuple[Any, ...]:
        profile_id: int | None = None
        if config.strategy_timeframe_profile is not None and config.strategy_timeframe_profile.id > 0:
            profile_id = int(config.strategy_timeframe_profile.id)

        roles_json: str | None = None
        if config.timeframe_roles is not None:
            roles_json = json.dumps(dict(config.timeframe_roles.roles), sort_keys=True)

        sl_tf = config.stop_loss_monitor_timeframe.lower() if config.stop_loss_monitor_timeframe else None
        tp_tf = config.take_profit_monitor_timeframe.lower() if config.take_profit_monitor_timeframe else None

        return (
            slot_id,
            config.asset_symbol,
            config.strategy.code,
            profile_id,
            roles_json,
            config.execution_mode.value,
            str(config.capital_max),
            config.risk_type.value,
            str(config.risk_max),
            int(config.leverage_max),
            int(config.max_positions),
            int(config.max_trades) if config.max_trades is not None else None,
            1 if config.dynamic_stop_loss_enabled else 0,
            sl_tf,
            1 if config.dynamic_take_profit_enabled else 0,
            tp_tf,
            str(config.tp_sl_mode).upper(),
            1 if config.break_even_enabled else 0,
            1 if config.trailing_stop_enabled else 0,
            (str(config.paper_initial_capital) if config.paper_initial_capital is not None else None),
            now_iso,
            now_iso,
        )

    @staticmethod
    def _from_row(row: sqlite3.Row) -> SlotConfig:
        strategy_code = str(row["strategy_code"])
        try:
            strategy: Strategy = get_strategy(strategy_code)
        except KeyError as exc:
            raise ValueError(f"strategy_code inconnu en base : {strategy_code!r}") from exc

        profile: TimeframeProfile | None = None
        prof_id = row["strategy_timeframe_profile_id"]
        if prof_id is not None and int(prof_id) > 0:
            try:
                profile = get_profile(int(prof_id))
            except KeyError as exc:
                raise ValueError(f"strategy_timeframe_profile_id inconnu en base : {prof_id!r}") from exc

        roles_cfg: TimeframeRoleConfig | None = None
        roles_raw = row["timeframe_roles_json"]
        if roles_raw:
            roles_dict = json.loads(roles_raw)
            roles_cfg = TimeframeRoleConfig(roles=roles_dict)

        sl_tf_raw = row["stop_loss_monitor_timeframe"]
        sl_tf: str | None = None
        if sl_tf_raw is not None:
            s = str(sl_tf_raw).lower()
            if s in MONITOR_TIMEFRAMES:
                sl_tf = s
            else:
                try:
                    sl_tf = ID_TO_MONITOR_TIMEFRAME.get(int(sl_tf_raw))
                except (ValueError, TypeError):
                    sl_tf = None

        tp_tf_raw = row["take_profit_monitor_timeframe"]
        tp_tf: str | None = None
        if tp_tf_raw is not None:
            s = str(tp_tf_raw).lower()
            if s in MONITOR_TIMEFRAMES:
                tp_tf = s
            else:
                try:
                    tp_tf = ID_TO_MONITOR_TIMEFRAME.get(int(tp_tf_raw))
                except (ValueError, TypeError):
                    tp_tf = None

        max_trades_raw = row["max_trades"]
        max_trades = int(max_trades_raw) if max_trades_raw is not None else None

        return SlotConfig(
            asset_symbol=str(row["asset_symbol"]),
            strategy=strategy,
            strategy_timeframe_profile=profile,
            timeframe_roles=roles_cfg,
            execution_mode=TradingMode(str(row["execution_mode"])),
            capital_max=float(row["capital_max"]),
            risk_type=RiskType(str(row["risk_type"])),
            risk_max=float(row["risk_max"]),
            leverage_max=int(row["leverage_max"]),
            max_positions=int(row["max_positions"]),
            max_trades=max_trades,
            dynamic_stop_loss_enabled=bool(row["dynamic_stop_loss_enabled"]),
            stop_loss_monitor_timeframe=sl_tf,
            dynamic_take_profit_enabled=bool(row["dynamic_take_profit_enabled"]),
            take_profit_monitor_timeframe=tp_tf,
            tp_sl_mode=(str(row["tp_sl_mode"]).upper() if "tp_sl_mode" in row.keys() else None),
            break_even_enabled=(bool(row["break_even_enabled"]) if "break_even_enabled" in row.keys() else None),
            trailing_stop_enabled=(bool(row["trailing_stop_enabled"]) if "trailing_stop_enabled" in row.keys() else None),
            paper_initial_capital=(
                float(row["paper_initial_capital"])
                if "paper_initial_capital" in row.keys() and row["paper_initial_capital"] is not None
                else None
            ),
        )

    # ==========================================================
    # CRUD SQLite (Signatures compatibles SlotConfigRepository)
    # ==========================================================

    def _save_sync(self, slot_id: str, config: SlotConfig, insert_only: bool = False) -> None:
        conn = self._require_conn()
        now_iso = _utc_now_iso()
        vals = self._to_row(slot_id, config, now_iso)
        try:
            conn.execute("BEGIN")
            if insert_only:
                conn.execute(
                    """
                    INSERT INTO slot_configs (
                        slot_id, asset_symbol, strategy_code, strategy_timeframe_profile_id,
                        timeframe_roles_json, execution_mode, capital_max, risk_type, risk_max,
                        leverage_max, max_positions, max_trades, dynamic_stop_loss_enabled,
                        stop_loss_monitor_timeframe, dynamic_take_profit_enabled,
                        take_profit_monitor_timeframe, tp_sl_mode, break_even_enabled,
                        trailing_stop_enabled, paper_initial_capital, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    vals,
                )
            else:
                conn.execute(
                    """
                    INSERT INTO slot_configs (
                        slot_id, asset_symbol, strategy_code, strategy_timeframe_profile_id,
                        timeframe_roles_json, execution_mode, capital_max, risk_type, risk_max,
                        leverage_max, max_positions, max_trades, dynamic_stop_loss_enabled,
                        stop_loss_monitor_timeframe, dynamic_take_profit_enabled,
                        take_profit_monitor_timeframe, tp_sl_mode, break_even_enabled,
                        trailing_stop_enabled, paper_initial_capital, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(slot_id) DO UPDATE SET
                        asset_symbol = excluded.asset_symbol,
                        strategy_code = excluded.strategy_code,
                        strategy_timeframe_profile_id = excluded.strategy_timeframe_profile_id,
                        timeframe_roles_json = excluded.timeframe_roles_json,
                        execution_mode = excluded.execution_mode,
                        capital_max = excluded.capital_max,
                        risk_type = excluded.risk_type,
                        risk_max = excluded.risk_max,
                        leverage_max = excluded.leverage_max,
                        max_positions = excluded.max_positions,
                        max_trades = excluded.max_trades,
                        dynamic_stop_loss_enabled = excluded.dynamic_stop_loss_enabled,
                        stop_loss_monitor_timeframe = excluded.stop_loss_monitor_timeframe,
                        dynamic_take_profit_enabled = excluded.dynamic_take_profit_enabled,
                        take_profit_monitor_timeframe = excluded.take_profit_monitor_timeframe,
                        tp_sl_mode = excluded.tp_sl_mode,
                        break_even_enabled = excluded.break_even_enabled,
                        trailing_stop_enabled = excluded.trailing_stop_enabled,
                        paper_initial_capital = excluded.paper_initial_capital,
                        updated_at = excluded.updated_at
                    """,
                    vals,
                )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    async def save(self, *, slot: Slot | str, config: SlotConfig) -> None:
        """Insère ou met à jour de manière atomique la configuration d'un slot."""
        await self._ensure_initialized()
        slot_id = _resolve_slot_id(slot)
        async with self._db_lock:
            await self._run_db(self._save_sync, slot_id, config, False)

    async def create(self, *, slot: Slot | str, config: SlotConfig) -> None:
        """Enregistre une nouvelle configuration de slot."""
        await self._ensure_initialized()
        slot_id = _resolve_slot_id(slot)
        try:
            async with self._db_lock:
                await self._run_db(self._save_sync, slot_id, config, True)
        except Exception as exc:
            raise RuntimeError("Impossible d'enregistrer la configuration du slot.") from exc

    async def update(self, *, slot: Slot | str, config: SlotConfig) -> None:
        """Met à jour la configuration d'un slot."""
        await self._ensure_initialized()
        slot_id = _resolve_slot_id(slot)
        try:
            async with self._db_lock:
                await self._run_db(self._save_sync, slot_id, config, False)
        except Exception as exc:
            raise RuntimeError("Impossible de mettre à jour la configuration du slot.") from exc

    def _get_sync(self, slot_id: str) -> SlotConfig | None:
        conn = self._require_conn()
        row = conn.execute(
            "SELECT * FROM slot_configs WHERE slot_id = ?",
            (slot_id,),
        ).fetchone()
        if row is None:
            return None
        return self._from_row(row)

    async def get(self, *, slot: Slot | str) -> SlotConfig | None:
        """Retourne la configuration d'un slot, ou None si absente."""
        await self._ensure_initialized()
        slot_id = _resolve_slot_id(slot)
        async with self._db_lock:
            return await self._run_db(self._get_sync, slot_id)

    def _delete_sync(self, slot_id: str) -> bool:
        conn = self._require_conn()
        try:
            conn.execute("BEGIN")
            cur = conn.execute("DELETE FROM slot_configs WHERE slot_id = ?", (slot_id,))
            conn.commit()
            return cur.rowcount > 0
        except Exception:
            conn.rollback()
            raise

    async def delete(self, *, slot: Slot | str) -> bool:
        """Supprime la configuration d'un slot."""
        await self._ensure_initialized()
        slot_id = _resolve_slot_id(slot)
        async with self._db_lock:
            return await self._run_db(self._delete_sync, slot_id)

    def _list_all_sync(self) -> dict[str, SlotConfig]:
        conn = self._require_conn()
        rows = conn.execute("SELECT * FROM slot_configs ORDER BY slot_id ASC").fetchall()
        return {str(row["slot_id"]): self._from_row(row) for row in rows}

    async def list_all(self) -> dict[str, SlotConfig]:
        """Retourne toutes les configurations locales indexées par slot_id."""
        await self._ensure_initialized()
        async with self._db_lock:
            return await self._run_db(self._list_all_sync)

    async def get_or_create_default(
        self,
        *,
        slot: Slot,
        asset_symbol: str,
        strategy: Strategy,
        strategy_timeframe_profile: TimeframeProfile,
        execution_mode: TradingMode,
        capital_max: float,
        risk_type: RiskType,
        risk_max: float,
        leverage_max: int,
    ) -> SlotConfig:
        existing = await self.get(slot=slot)
        if existing is not None:
            return existing

        config = SlotConfig(
            asset_symbol=asset_symbol,
            strategy=strategy,
            strategy_timeframe_profile=strategy_timeframe_profile,
            execution_mode=execution_mode,
            capital_max=capital_max,
            risk_type=risk_type,
            risk_max=risk_max,
            leverage_max=leverage_max,
        )
        await self.create(slot=slot, config=config)
        return config
