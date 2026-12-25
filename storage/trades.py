"""
storage/trades.py

Repository SQLite WAL transactionnel pour la persistance locale des trades DEMO
dans `data/trading_state.db` (Étape 4 — Migration SQLite WAL).

Garanties :
1. Zéro dépendance à Supabase ou à l'ancienne Outbox distante.
2. Mode WAL (`PRAGMA journal_mode=WAL`), `synchronous=NORMAL`, `busy_timeout=5000`,
   et transactions atomiques explicites (`BEGIN IMMEDIATE ... COMMIT` / `ROLLBACK`).
3. Tous les montants, prix, quantités, frais et PnL (`Decimal`) sont stockés en `TEXT`
   exact sans jamais transiter par `float` en base.
4. Isolation stricte vis-à-vis du Paper Trading interne (`data/paper_trading.db`) :
   aucun trade `PAPER` n'est accepté (`_assert_not_paper` + contrainte SQL `CHECK`).
5. Affectation de `trade.id` en mémoire uniquement après confirmation du `COMMIT` SQLite.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
import json
import logging
from pathlib import Path
import sqlite3
from typing import TYPE_CHECKING, Any, Callable, TypeVar
from uuid import uuid4

from config.capital_profiles import CapitalProfile
from config.leverage_profiles import LeverageProfile
from config.risk_profiles import RiskProfile, RiskType
from config.settings import (
    TRADING_STATE_SQLITE_BUSY_TIMEOUT_MS,
    TRADING_STATE_SQLITE_PATH,
)
from config.strategies import STRATEGIES, Strategy
from config.timeframe_profiles import TIMEFRAME_PROFILES, TimeframeProfile
from config.trading_mode import TradingEnvironment
from strategy.models import (
    Trade,
    TradeSide,
    TradeStatus,
)

if TYPE_CHECKING:
    from core.models.slot import Slot

_T = TypeVar("_T")

logger = logging.getLogger(__name__)

TRADING_STATE_SCHEMA_VERSION = "2"

_DECIMAL_FIELDS: tuple[str, ...] = (
    "entry_price",
    "quantity",
    "initial_stop_loss",
    "stop_loss",
    "take_profit",
    "exit_price",
    "pnl",
    "gross_pnl",
    "net_pnl",
    "pnl_percent",
    "roe_percent",
    "reward_risk_ratio",
    "entry_fee",
    "exit_fee",
    "fees",
    "slippage",
    "last_swing_sl",
)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _dt_to_iso(dt: datetime | None) -> str | None:
    norm = _normalize_utc(dt)
    return norm.isoformat() if norm is not None else None


def _iso_to_dt(raw: str | None) -> datetime | None:
    if raw is None or not str(raw).strip():
        return None
    parsed = datetime.fromisoformat(str(raw).strip())
    return _normalize_utc(parsed)


def _dec_to_text(val: Decimal | int | str | float | None, *, field_name: str, required: bool = False) -> str | None:
    if val is None:
        if required:
            raise ValueError(f"Le champ Decimal obligatoire '{field_name}' ne peut pas être None.")
        return None
    try:
        dec = val if isinstance(val, Decimal) else Decimal(str(val))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"Valeur Decimal invalide pour '{field_name}': {val!r}") from exc
    if not dec.is_finite():
        raise ValueError(f"Valeur Decimal non finie interdite pour '{field_name}': {val!r}")
    return str(dec)


def _text_to_dec(raw: Any, *, default: Decimal | None = None) -> Decimal | None:
    if raw is None or str(raw).strip() == "":
        return default
    if isinstance(raw, Decimal):
        return raw
    return Decimal(str(raw).strip())


def validate_trading_state_db_path(sqlite_path: str) -> str:
    clean = str(sqlite_path or "").strip()
    if not clean:
        raise ValueError("Chemin SQLite trading_state invalide (vide).")
    if clean != ":memory:" and Path(clean).name.lower() == "paper_trading.db":
        raise ValueError(
            "VIOLATION ISOLATION : TradeRepository/SignalRepository ne doivent jamais pointer vers paper_trading.db."
        )
    return clean


def ensure_trading_state_schema(conn: sqlite3.Connection) -> None:
    """
    Crée de façon idempotente, atomique et non destructive le schéma complet
    (`trading_state_meta`, `trades`, `signals` et index) dans `data/trading_state.db`.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trading_state_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS trades (
                id TEXT PRIMARY KEY,
                client_trade_uid TEXT NOT NULL,
                slot_id TEXT NOT NULL,
                trading_mode TEXT NOT NULL CHECK (trading_mode IN ('demo', 'live')),
                symbol TEXT NOT NULL CHECK (length(trim(symbol)) > 0),
                side TEXT NOT NULL CHECK (side IN ('BUY', 'SELL')),
                status TEXT NOT NULL CHECK (status IN ('PENDING', 'OPEN', 'CLOSED', 'CANCELED', 'CANCELLED')),
                strategy_name TEXT NOT NULL,
                strategy_json TEXT NOT NULL,
                timeframe_profile_name TEXT NULL,
                timeframe_profile_json TEXT NULL,
                capital_profile_json TEXT NOT NULL,
                risk_profile_json TEXT NOT NULL,
                leverage_profile_json TEXT NOT NULL,
                entry_price TEXT NOT NULL,
                quantity TEXT NOT NULL,
                initial_stop_loss TEXT NULL,
                stop_loss TEXT NOT NULL,
                take_profit TEXT NOT NULL,
                initial_take_profit TEXT NULL,
                tp_sl_policy_json TEXT NULL,
                exit_price TEXT NULL,
                pnl TEXT NULL,
                gross_pnl TEXT NULL,
                net_pnl TEXT NULL,
                pnl_percent TEXT NULL,
                roe_percent TEXT NULL,
                reward_risk_ratio TEXT NULL,
                entry_fee TEXT NULL,
                exit_fee TEXT NULL,
                fees TEXT NULL,
                slippage TEXT NULL,
                is_be_reached INTEGER NOT NULL DEFAULT 0 CHECK (is_be_reached IN (0, 1)),
                Trailing_activated INTEGER NOT NULL DEFAULT 0 CHECK (Trailing_activated IN (0, 1)),
                last_swing_sl TEXT NULL,
                exit_reason TEXT NULL,
                pnl_source TEXT NULL,
                exchange_order_id TEXT NULL,
                exchange_close_order_id TEXT NULL,
                exchange_position_id TEXT NULL,
                analysis_time_sec REAL NULL,
                execution_time_sec REAL NULL,
                created_at TEXT NOT NULL,
                closed_at TEXT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE (trading_mode, client_trade_uid)
            );
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_trades_slot_status
                ON trades (slot_id, status);
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_trades_status
                ON trades (status);
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_trades_mode_status_closed
                ON trades (trading_mode, status, closed_at DESC, id DESC);
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS signals (
                id TEXT PRIMARY KEY,
                slot_id TEXT NULL,
                symbol TEXT NULL,
                strategy TEXT NOT NULL,
                status TEXT NOT NULL,
                spot_bias TEXT NOT NULL,
                futures_bias TEXT NOT NULL,
                premium_discount_json TEXT NULL,
                sweep_json TEXT NULL,
                mss_json TEXT NULL,
                fvg_json TEXT NULL,
                bos_json TEXT NULL,
                trade_plan_json TEXT NULL,
                reason TEXT NULL,
                created_at TEXT NOT NULL
            );
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_signals_created_at
                ON signals (created_at DESC, id DESC);
            """
        )
        conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_signals_status_created_at
                ON signals (status, created_at DESC);
            """
        )
        # Migration additive idempotente v1 -> v2 : snapshot TP/SL figé par position.
        trade_cols = {
            str(row[1])
            for row in conn.execute("PRAGMA table_info(trades);").fetchall()
        }
        if "initial_take_profit" not in trade_cols:
            conn.execute("ALTER TABLE trades ADD COLUMN initial_take_profit TEXT NULL;")
        if "tp_sl_policy_json" not in trade_cols:
            conn.execute("ALTER TABLE trades ADD COLUMN tp_sl_policy_json TEXT NULL;")

        conn.execute(
            """
            INSERT OR REPLACE INTO trading_state_meta (key, value, updated_at)
            VALUES (?, ?, ?)
            """,
            ("schema_version", TRADING_STATE_SCHEMA_VERSION, _utc_now().isoformat()),
        )
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise


class TradeRepository:
    """
    Responsable du stockage et de la persistance locale des trades DEMO dans SQLite WAL
    (`data/trading_state.db`).
    Toutes les opérations SQLite sont exécutées hors boucle d'événements asyncio sur un
    worker dédié (`ThreadPoolExecutor(max_workers=1)`) avec transactions `BEGIN IMMEDIATE`.
    """

    def __init__(
        self,
        *,
        sqlite_path: str | None = None,
        busy_timeout_ms: int | None = None,
    ) -> None:
        resolved_path = sqlite_path if sqlite_path is not None else TRADING_STATE_SQLITE_PATH
        resolved_timeout = (
            busy_timeout_ms if busy_timeout_ms is not None else TRADING_STATE_SQLITE_BUSY_TIMEOUT_MS
        )
        self._sqlite_path = validate_trading_state_db_path(resolved_path)
        self._busy_timeout_ms = max(500, int(resolved_timeout))
        self._conn: sqlite3.Connection | None = None
        self._executor: ThreadPoolExecutor | None = None
        self._db_lock = asyncio.Lock()
        self._outbox: Any | None = None

    @property
    def sqlite_path(self) -> str:
        return self._sqlite_path

    @property
    def is_open(self) -> bool:
        return self._conn is not None

    def set_outbox(self, outbox: Any | None) -> None:
        """Compatibilité d'interface : l'Outbox Supabase n'est plus utilisée en SQLite WAL direct."""
        self._outbox = None

    @staticmethod
    def _assert_not_paper(trade: Trade) -> None:
        if getattr(getattr(trade, "slot", None), "trading_mode", None) == TradingEnvironment.PAPER:
            raise ValueError(
                "VIOLATION ISOLATION : Un trade PAPER ne doit jamais être enregistré dans la table 'trades'."
            )

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("TradeRepository SQLite n'est pas initialisé.")
        return self._conn

    async def _run_db(self, fn: Callable[..., _T], *args: Any) -> _T:
        if self._executor is None:
            raise RuntimeError("TradeRepository executor non initialisé.")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    def _init_sync(self) -> None:
        if self._conn is not None:
            return
        if self._sqlite_path != ":memory:":
            Path(self._sqlite_path).parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            self._sqlite_path,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        mode_row = conn.execute("PRAGMA journal_mode=WAL;").fetchone()
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute(f"PRAGMA busy_timeout={self._busy_timeout_ms};")
        ensure_trading_state_schema(conn)
        self._conn = conn
        mode = str(mode_row[0]).lower() if mode_row else "unknown"
        logger.info("TradeRepository SQLite initialisé (mode=%s, path=%s).", mode, self._sqlite_path)

    async def initialize(self) -> None:
        """Initialise la connexion SQLite WAL et garantit le schéma non destructif."""
        async with self._db_lock:
            if self._conn is not None:
                return
            if self._executor is None:
                self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sqlite-trades")
            await self._run_db(self._init_sync)

    async def _ensure_initialized(self) -> None:
        if self._conn is None:
            await self.initialize()

    def _close_sync(self) -> None:
        if self._conn is not None:
            if self._conn.in_transaction:
                try:
                    self._conn.execute("ROLLBACK")
                except Exception:
                    pass
            self._conn.close()
            self._conn = None

    async def close(self) -> None:
        """Ferme proprement la connexion SQLite et son exécuteur."""
        async with self._db_lock:
            if self._conn is not None and self._executor is not None:
                await self._run_db(self._close_sync)
            if self._executor is not None:
                self._executor.shutdown(wait=True)
                self._executor = None

    # ==========================================================
    # Sérialisation & Désérialisation SQLite
    # ==========================================================

    @staticmethod
    def _serialize_strategy(strategy: Strategy) -> tuple[str, str]:
        strat_dict = asdict(strategy)
        return str(strategy.name), json.dumps(strat_dict, ensure_ascii=False)

    @staticmethod
    def _deserialize_strategy(name_raw: str | None, json_raw: str | None) -> Strategy:
        if json_raw:
            data = json.loads(json_raw)
            if isinstance(data, dict):
                return Strategy(**data)
        name = str(name_raw or "Strategy_1")
        for strat in STRATEGIES:
            if strat.name == name or strat.code == name.lower():
                return strat
        return Strategy(
            id=99,
            code=name.lower(),
            name=name,
            description="Reconstruit depuis SQLite",
        )

    @staticmethod
    def _serialize_timeframe_profile(tf_profile: TimeframeProfile | None) -> tuple[str | None, str | None]:
        if tf_profile is None:
            return None, None
        tf_dict = asdict(tf_profile)
        return str(tf_profile.name), json.dumps(tf_dict, ensure_ascii=False)

    @staticmethod
    def _deserialize_timeframe_profile(
        name_raw: str | None,
        json_raw: str | None,
    ) -> TimeframeProfile | None:
        if json_raw is None and name_raw is None:
            return None
        if json_raw:
            data = json.loads(json_raw)
            if isinstance(data, dict):
                return TimeframeProfile(**data)
        name = str(name_raw)
        for tfp in TIMEFRAME_PROFILES:
            if tfp.name == name:
                return tfp
        return TimeframeProfile(id=99, name=name, htf="1h", ltf="5m")

    @staticmethod
    def _serialize_risk_profile(risk_profile: RiskProfile) -> str:
        rp_dict = asdict(risk_profile)
        if isinstance(rp_dict.get("type"), Enum):
            rp_dict["type"] = rp_dict["type"].value
        return json.dumps(rp_dict, ensure_ascii=False)

    @staticmethod
    def _deserialize_risk_profile(json_raw: str) -> RiskProfile:
        rp_dict = json.loads(json_raw)
        if "type" in rp_dict and isinstance(rp_dict["type"], str):
            rp_dict["type"] = RiskType(rp_dict["type"])
        return RiskProfile(**rp_dict)

    def _build_row_params(
        self,
        *,
        trade: Trade,
        trade_id: str,
        client_trade_uid: str,
        created_at_dt: datetime,
        updated_at_dt: datetime,
    ) -> dict[str, Any]:
        if trade.slot is None:
            raise ValueError("trade.slot est obligatoire.")
        slot_id = str(trade.slot.slot_id).strip()
        if not slot_id:
            raise ValueError("trade.slot.slot_id est vide.")
        trading_mode = trade.slot.trading_mode.value

        side_val = trade.side.value if isinstance(trade.side, Enum) else str(trade.side).strip().upper()
        status_val = trade.status.value if isinstance(trade.status, Enum) else str(trade.status).strip().upper()

        strat_name, strat_json = self._serialize_strategy(trade.strategy)
        tf_name, tf_json = self._serialize_timeframe_profile(trade.timeframe_profile)
        cap_json = json.dumps(asdict(trade.capital_profile), ensure_ascii=False)
        risk_json = self._serialize_risk_profile(trade.risk_profile)
        lev_json = json.dumps(asdict(trade.leverage_profile), ensure_ascii=False)

        trailing_flag = 1 if bool(getattr(trade, "Trailing_activated", False)) else 0
        be_flag = 1 if bool(getattr(trade, "is_be_reached", False)) else 0

        analysis_sec = (
            float(trade.analysis_time.total_seconds())
            if isinstance(trade.analysis_time, timedelta)
            else None
        )
        execution_sec = (
            float(trade.execution_time.total_seconds())
            if isinstance(trade.execution_time, timedelta)
            else None
        )

        return {
            "id": trade_id,
            "client_trade_uid": client_trade_uid,
            "slot_id": slot_id,
            "trading_mode": trading_mode,
            "symbol": str(trade.symbol).strip(),
            "side": side_val,
            "status": status_val,
            "strategy_name": strat_name,
            "strategy_json": strat_json,
            "timeframe_profile_name": tf_name,
            "timeframe_profile_json": tf_json,
            "capital_profile_json": cap_json,
            "risk_profile_json": risk_json,
            "leverage_profile_json": lev_json,
            "entry_price": _dec_to_text(trade.entry_price, field_name="entry_price", required=True),
            "quantity": _dec_to_text(trade.quantity, field_name="quantity", required=True),
            "initial_stop_loss": _dec_to_text(trade.initial_stop_loss, field_name="initial_stop_loss", required=False),
            "stop_loss": _dec_to_text(trade.stop_loss, field_name="stop_loss", required=True),
            "take_profit": _dec_to_text(trade.take_profit, field_name="take_profit", required=True),
            "exit_price": _dec_to_text(trade.exit_price, field_name="exit_price"),
            "pnl": _dec_to_text(trade.pnl, field_name="pnl"),
            "gross_pnl": _dec_to_text(trade.gross_pnl, field_name="gross_pnl"),
            "net_pnl": _dec_to_text(trade.net_pnl, field_name="net_pnl"),
            "pnl_percent": _dec_to_text(trade.pnl_percent, field_name="pnl_percent"),
            "roe_percent": _dec_to_text(trade.roe_percent, field_name="roe_percent"),
            "reward_risk_ratio": _dec_to_text(trade.reward_risk_ratio, field_name="reward_risk_ratio"),
            "entry_fee": _dec_to_text(trade.entry_fee, field_name="entry_fee"),
            "exit_fee": _dec_to_text(trade.exit_fee, field_name="exit_fee"),
            "fees": _dec_to_text(trade.fees, field_name="fees"),
            "slippage": _dec_to_text(trade.slippage, field_name="slippage"),
            "is_be_reached": be_flag,
            "Trailing_activated": trailing_flag,
            "last_swing_sl": _dec_to_text(trade.last_swing_sl, field_name="last_swing_sl"),
            "initial_take_profit": _dec_to_text(
                getattr(trade, "initial_take_profit", None),
                field_name="initial_take_profit",
            ),
            "tp_sl_policy_json": getattr(trade, "tp_sl_policy_json", None),
            "exit_reason": trade.exit_reason,
            "pnl_source": trade.pnl_source,
            "exchange_order_id": trade.exchange_order_id,
            "exchange_close_order_id": trade.exchange_close_order_id,
            "exchange_position_id": trade.exchange_position_id,
            "analysis_time_sec": analysis_sec,
            "execution_time_sec": execution_sec,
            "created_at": _dt_to_iso(created_at_dt),
            "closed_at": _dt_to_iso(trade.closed_at),
            "updated_at": _dt_to_iso(updated_at_dt),
        }

    def _from_row(self, row: sqlite3.Row) -> Trade:
        slot_id = row["slot_id"]
        if not slot_id:
            raise RuntimeError("Champ 'slot_id' manquant dans l'enregistrement SQLite trades.")

        trading_mode_value = row["trading_mode"]
        if not trading_mode_value:
            raise RuntimeError("Champ 'trading_mode' manquant dans l'enregistrement SQLite trades.")

        try:
            trading_environment = TradingEnvironment(trading_mode_value)
        except ValueError as exc:
            raise RuntimeError(
                f"TradingEnvironment invalide dans SQLite trades : '{trading_mode_value}'."
            ) from exc

        try:
            from core.slot_registry import get_slot

            slot = get_slot(slot_id)
        except KeyError as exc:
            raise RuntimeError(f"Slot inconnu dans SQLite trades : '{slot_id}'.") from exc

        if trading_environment is not slot.trading_mode:
            raise RuntimeError(
                f"Incohérence entre le slot '{slot_id}' ({slot.trading_mode.value}) "
                f"et son environnement dans SQLite trades ({trading_environment.value})."
            )

        raw_status = str(row["status"]).strip().upper()
        if raw_status == "CANCELLED":
            raw_status = TradeStatus.CANCELED.value
        status = TradeStatus(raw_status)
        side = TradeSide(str(row["side"]).strip().upper())

        strategy = self._deserialize_strategy(row["strategy_name"], row["strategy_json"])
        timeframe_profile = self._deserialize_timeframe_profile(
            row["timeframe_profile_name"],
            row["timeframe_profile_json"],
        )
        capital_profile = CapitalProfile(**json.loads(row["capital_profile_json"]))
        risk_profile = self._deserialize_risk_profile(row["risk_profile_json"])
        leverage_profile = LeverageProfile(**json.loads(row["leverage_profile_json"]))

        entry_price = _text_to_dec(row["entry_price"])
        quantity = _text_to_dec(row["quantity"])
        stop_loss = _text_to_dec(row["stop_loss"])
        take_profit = _text_to_dec(row["take_profit"])
        if entry_price is None or quantity is None or stop_loss is None or take_profit is None:
            raise RuntimeError(f"Champs Decimal obligatoires manquants pour le trade id='{row['id']}'.")

        initial_sl = _text_to_dec(row["initial_stop_loss"], default=stop_loss)
        assert initial_sl is not None

        slippage_val = _text_to_dec(row["slippage"], default=Decimal("0"))
        assert slippage_val is not None

        analysis_td = (
            timedelta(seconds=float(row["analysis_time_sec"]))
            if row["analysis_time_sec"] is not None
            else None
        )
        execution_td = (
            timedelta(seconds=float(row["execution_time_sec"]))
            if row["execution_time_sec"] is not None
            else None
        )

        return Trade(
            id=str(row["id"]),
            client_trade_uid=str(row["client_trade_uid"]) if row["client_trade_uid"] else None,
            slot=slot,
            symbol=str(row["symbol"]),
            strategy=strategy,
            timeframe_profile=timeframe_profile,  # type: ignore[arg-type]
            side=side,
            status=status,
            entry_price=entry_price,
            quantity=quantity,
            initial_stop_loss=initial_sl,
            stop_loss=stop_loss,
            take_profit=take_profit,
            capital_profile=capital_profile,
            risk_profile=risk_profile,
            leverage_profile=leverage_profile,
            exit_price=_text_to_dec(row["exit_price"]),
            pnl=_text_to_dec(row["pnl"]),
            gross_pnl=_text_to_dec(row["gross_pnl"]),
            net_pnl=_text_to_dec(row["net_pnl"]),
            pnl_percent=_text_to_dec(row["pnl_percent"]),
            roe_percent=_text_to_dec(row["roe_percent"]),
            reward_risk_ratio=_text_to_dec(row["reward_risk_ratio"]),
            entry_fee=_text_to_dec(row["entry_fee"]),
            exit_fee=_text_to_dec(row["exit_fee"]),
            fees=_text_to_dec(row["fees"]),
            slippage=slippage_val,
            exit_reason=row["exit_reason"],
            pnl_source=row["pnl_source"],
            exchange_order_id=row["exchange_order_id"],
            exchange_close_order_id=row["exchange_close_order_id"],
            exchange_position_id=row["exchange_position_id"],
            is_be_reached=bool(int(row["is_be_reached"])),
            last_swing_sl=_text_to_dec(row["last_swing_sl"]),
            initial_take_profit=(
                _text_to_dec(row["initial_take_profit"])
                if "initial_take_profit" in row.keys()
                else None
            ),
            tp_sl_policy_json=(
                row["tp_sl_policy_json"]
                if "tp_sl_policy_json" in row.keys()
                else None
            ),
            analysis_time=analysis_td,
            execution_time=execution_td,
            created_at=_iso_to_dt(row["created_at"]),
            closed_at=_iso_to_dt(row["closed_at"]),
        )

    # ==========================================================
    # Opérations synchrones transactionnelles (exécutées dans le ThreadPool)
    # ==========================================================

    def _create_sync(
        self,
        params: dict[str, Any],
    ) -> None:
        conn = self._require_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                INSERT INTO trades (
                    id, client_trade_uid, slot_id, trading_mode, symbol, side, status,
                    strategy_name, strategy_json, timeframe_profile_name, timeframe_profile_json,
                    capital_profile_json, risk_profile_json, leverage_profile_json,
                    entry_price, quantity, initial_stop_loss, stop_loss, take_profit,
                    exit_price, pnl, gross_pnl, net_pnl, pnl_percent, roe_percent,
                    reward_risk_ratio, entry_fee, exit_fee, fees, slippage,
                    is_be_reached, Trailing_activated, last_swing_sl,
                    initial_take_profit, tp_sl_policy_json,
                    exit_reason, pnl_source,
                    exchange_order_id, exchange_close_order_id, exchange_position_id,
                    analysis_time_sec, execution_time_sec,
                    created_at, closed_at, updated_at
                ) VALUES (
                    :id, :client_trade_uid, :slot_id, :trading_mode, :symbol, :side, :status,
                    :strategy_name, :strategy_json, :timeframe_profile_name, :timeframe_profile_json,
                    :capital_profile_json, :risk_profile_json, :leverage_profile_json,
                    :entry_price, :quantity, :initial_stop_loss, :stop_loss, :take_profit,
                    :exit_price, :pnl, :gross_pnl, :net_pnl, :pnl_percent, :roe_percent,
                    :reward_risk_ratio, :entry_fee, :exit_fee, :fees, :slippage,
                    :is_be_reached, :Trailing_activated, :last_swing_sl,
                    :initial_take_profit, :tp_sl_policy_json,
                    :exit_reason, :pnl_source,
                    :exchange_order_id, :exchange_close_order_id, :exchange_position_id,
                    :analysis_time_sec, :execution_time_sec,
                    :created_at, :closed_at, :updated_at
                )
                """,
                params,
            )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    def _update_sync(self, trade: Trade, trade_id: str, now_dt: datetime) -> tuple[str, datetime]:
        conn = self._require_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            existing = conn.execute(
                "SELECT client_trade_uid, created_at, initial_take_profit, tp_sl_policy_json FROM trades WHERE id = ?",
                (trade_id,),
            ).fetchone()
            if existing is None:
                conn.execute("ROLLBACK")
                raise RuntimeError(
                    f"Échec de mise à jour : aucun trade trouvé avec l'id '{trade_id}' dans SQLite."
                )

            resolved_uid = (
                str(trade.client_trade_uid).strip()
                if getattr(trade, "client_trade_uid", None) and str(trade.client_trade_uid).strip()
                else str(existing["client_trade_uid"])
            )
            resolved_created = (
                _normalize_utc(trade.created_at)
                or _iso_to_dt(existing["created_at"])
                or now_dt
            )
            params = self._build_row_params(
                trade=trade,
                trade_id=trade_id,
                client_trade_uid=resolved_uid,
                created_at_dt=resolved_created,
                updated_at_dt=now_dt,
            )
            # Immuabilité stricte : un snapshot/TP initial déjà persisté ne peut jamais être remplacé.
            if existing["initial_take_profit"] is not None:
                params["initial_take_profit"] = existing["initial_take_profit"]
            if existing["tp_sl_policy_json"] is not None:
                params["tp_sl_policy_json"] = existing["tp_sl_policy_json"]
            cur = conn.execute(
                """
                UPDATE trades SET
                    client_trade_uid = :client_trade_uid,
                    slot_id = :slot_id,
                    trading_mode = :trading_mode,
                    symbol = :symbol,
                    side = :side,
                    status = :status,
                    strategy_name = :strategy_name,
                    strategy_json = :strategy_json,
                    timeframe_profile_name = :timeframe_profile_name,
                    timeframe_profile_json = :timeframe_profile_json,
                    capital_profile_json = :capital_profile_json,
                    risk_profile_json = :risk_profile_json,
                    leverage_profile_json = :leverage_profile_json,
                    entry_price = :entry_price,
                    quantity = :quantity,
                    initial_stop_loss = :initial_stop_loss,
                    stop_loss = :stop_loss,
                    take_profit = :take_profit,
                    exit_price = :exit_price,
                    pnl = :pnl,
                    gross_pnl = :gross_pnl,
                    net_pnl = :net_pnl,
                    pnl_percent = :pnl_percent,
                    roe_percent = :roe_percent,
                    reward_risk_ratio = :reward_risk_ratio,
                    entry_fee = :entry_fee,
                    exit_fee = :exit_fee,
                    fees = :fees,
                    slippage = :slippage,
                    is_be_reached = :is_be_reached,
                    Trailing_activated = :Trailing_activated,
                    last_swing_sl = :last_swing_sl,
                    initial_take_profit = :initial_take_profit,
                    tp_sl_policy_json = :tp_sl_policy_json,
                    exit_reason = :exit_reason,
                    pnl_source = :pnl_source,
                    exchange_order_id = :exchange_order_id,
                    exchange_close_order_id = :exchange_close_order_id,
                    exchange_position_id = :exchange_position_id,
                    analysis_time_sec = :analysis_time_sec,
                    execution_time_sec = :execution_time_sec,
                    created_at = :created_at,
                    closed_at = :closed_at,
                    updated_at = :updated_at
                WHERE id = :id
                """,
                params,
            )
            if cur.rowcount == 0:
                conn.execute("ROLLBACK")
                raise RuntimeError(
                    f"Échec de mise à jour : aucun trade trouvé avec l'id '{trade_id}' dans SQLite."
                )
            conn.execute("COMMIT")
            return resolved_uid, resolved_created
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    def _get_sync(self, trade_id: str) -> sqlite3.Row | None:
        conn = self._require_conn()
        return conn.execute("SELECT * FROM trades WHERE id = ?", (trade_id,)).fetchone()

    def _get_open_for_slot_sync(self, slot_id: str) -> list[sqlite3.Row]:
        conn = self._require_conn()
        return conn.execute(
            "SELECT * FROM trades WHERE slot_id = ? AND status = ? ORDER BY created_at ASC, rowid ASC",
            (slot_id, TradeStatus.OPEN.value),
        ).fetchall()

    def _open_trades_sync(self) -> list[sqlite3.Row]:
        conn = self._require_conn()
        return conn.execute(
            "SELECT * FROM trades WHERE status = ? ORDER BY created_at ASC, rowid ASC",
            (TradeStatus.OPEN.value,),
        ).fetchall()

    def _all_sync(self) -> list[sqlite3.Row]:
        conn = self._require_conn()
        return conn.execute(
            "SELECT * FROM trades ORDER BY created_at ASC, rowid ASC"
        ).fetchall()

    def _delete_sync(self, trade_id: str) -> None:
        conn = self._require_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute("DELETE FROM trades WHERE id = ?", (trade_id,))
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    def _count_executed_for_slot_sync(self, slot_id: str) -> int:
        conn = self._require_conn()
        row = conn.execute(
            "SELECT COUNT(*) AS cnt FROM trades WHERE slot_id = ? AND status IN (?, ?)",
            (slot_id, TradeStatus.OPEN.value, TradeStatus.CLOSED.value),
        ).fetchone()
        return int(row["cnt"]) if row is not None else 0

    def _get_closed_sync(
        self,
        trading_mode_val: str | None,
        limit: int | None,
        offset: int,
    ) -> list[sqlite3.Row]:
        conn = self._require_conn()
        clauses = ["status = ?"]
        args: list[Any] = [TradeStatus.CLOSED.value]
        if trading_mode_val is not None:
            clauses.append("trading_mode = ?")
            args.append(trading_mode_val)

        where_sql = " AND ".join(clauses)
        order_sql = "ORDER BY COALESCE(closed_at, created_at) DESC, rowid DESC, id DESC"
        safe_offset = max(0, int(offset))

        if limit is not None:
            safe_limit = max(1, int(limit))
            sql = f"SELECT * FROM trades WHERE {where_sql} {order_sql} LIMIT ? OFFSET ?"
            args.extend([safe_limit, safe_offset])
        elif safe_offset > 0:
            sql = f"SELECT * FROM trades WHERE {where_sql} {order_sql} LIMIT -1 OFFSET ?"
            args.append(safe_offset)
        else:
            sql = f"SELECT * FROM trades WHERE {where_sql} {order_sql}"

        return conn.execute(sql, tuple(args)).fetchall()

    def _get_realized_pnl_sync(self, trading_mode_val: str | None) -> float:
        conn = self._require_conn()
        if trading_mode_val is not None:
            rows = conn.execute(
                "SELECT net_pnl, pnl FROM trades WHERE status = ? AND trading_mode = ?",
                (TradeStatus.CLOSED.value, trading_mode_val),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT net_pnl, pnl FROM trades WHERE status = ?",
                (TradeStatus.CLOSED.value,),
            ).fetchall()

        total = Decimal("0")
        for r in rows:
            raw = r["net_pnl"] if r["net_pnl"] is not None else r["pnl"]
            if raw is not None and str(raw).strip() != "":
                total += Decimal(str(raw).strip())
        return float(total)

    def _exists_sync(self, trade_id: str) -> bool:
        conn = self._require_conn()
        row = conn.execute("SELECT 1 FROM trades WHERE id = ?", (trade_id,)).fetchone()
        return row is not None

    # ==========================================================
    # API Publique Asynchrone (Signatures 100 % Compatibles)
    # ==========================================================

    async def create(
        self,
        *,
        trade: Trade,
    ) -> Trade:
        """
        Enregistre un nouveau trade DEMO dans SQLite WAL (`data/trading_state.db`).
        N'affecte `trade.id` en mémoire qu'après réussite complète du `COMMIT` SQLite.
        """
        if trade.id is not None and str(trade.id).strip():
            raise ValueError(
                f"Impossible de créer un trade possédant déjà un identifiant (id='{trade.id}'). "
                "Pour modifier un trade existant, utilisez update()."
            )
        self._assert_not_paper(trade)
        await self._ensure_initialized()

        generated_id = str(uuid4())
        existing_uid = getattr(trade, "client_trade_uid", None)
        candidate_uid = (
            str(existing_uid).strip()
            if existing_uid is not None and str(existing_uid).strip()
            else str(uuid4())
        )
        now_dt = _utc_now()
        created_dt = _normalize_utc(trade.created_at) or now_dt

        params = self._build_row_params(
            trade=trade,
            trade_id=generated_id,
            client_trade_uid=candidate_uid,
            created_at_dt=created_dt,
            updated_at_dt=now_dt,
        )

        trade_label = f"[{trade.symbol} {getattr(trade.side, 'value', trade.side)}]"
        try:
            async with self._db_lock:
                await self._run_db(self._create_sync, params)
        except sqlite3.IntegrityError as exc:
            raise ValueError(
                f"Violation d'intégrité ou doublon SQLite lors de la création du trade {trade_label} : {exc}"
            ) from exc
        except Exception as exc:
            raise RuntimeError(
                f"Erreur SQLite lors de la création du trade {trade_label} : {exc}"
            ) from exc

        # Affectation en mémoire uniquement APRÈS validation du COMMIT SQLite
        trade.id = generated_id
        trade.client_trade_uid = candidate_uid
        if trade.created_at is None:
            trade.created_at = created_dt

        logger.info(
            "Trade %s créé et persisté avec succès dans SQLite WAL (id='%s').",
            trade_label,
            trade.id,
        )
        return trade

    async def update(
        self,
        *,
        trade: Trade,
    ) -> Trade:
        """
        Met à jour un trade existant dans SQLite WAL de manière atomique et non bloquante.
        """
        self._assert_not_paper(trade)
        if trade.id is None or not str(trade.id).strip():
            raise ValueError(
                "Impossible de mettre à jour un trade sans identifiant ('trade.id' manquant ou vide)."
            )
        await self._ensure_initialized()

        trade_id = str(trade.id).strip()
        now_dt = _utc_now()

        try:
            async with self._db_lock:
                resolved_uid, resolved_created = await self._run_db(
                    self._update_sync,
                    trade,
                    trade_id,
                    now_dt,
                )
        except RuntimeError:
            raise
        except sqlite3.IntegrityError as exc:
            raise ValueError(
                f"Violation d'intégrité SQLite lors de la mise à jour du trade id='{trade_id}' : {exc}"
            ) from exc
        except Exception as exc:
            raise RuntimeError(
                f"Erreur SQLite lors de la mise à jour du trade id='{trade_id}' : {exc}"
            ) from exc

        if not getattr(trade, "client_trade_uid", None):
            trade.client_trade_uid = resolved_uid
        if trade.created_at is None:
            trade.created_at = resolved_created

        logger.debug("Trade id='%s' mis à jour avec succès dans SQLite WAL.", trade_id)
        return trade

    async def get(
        self,
        *,
        trade_id: str,
    ) -> Trade | None:
        """Retourne un Trade à partir de son identifiant, ou None s'il n'existe pas."""
        if not trade_id or not str(trade_id).strip():
            raise ValueError("trade_id invalide ou vide.")
        await self._ensure_initialized()

        clean_id = str(trade_id).strip()
        try:
            async with self._db_lock:
                row = await self._run_db(self._get_sync, clean_id)
        except Exception as exc:
            raise RuntimeError(f"Impossible de récupérer le trade id='{clean_id}' : {exc}") from exc

        if row is None:
            return None
        return self._from_row(row)

    async def get_open_trades_for_slot(
        self,
        *,
        slot: Slot,
    ) -> list[Trade]:
        """Retourne toutes les positions ouvertes appartenant à un slot."""
        await self._ensure_initialized()
        try:
            async with self._db_lock:
                rows = await self._run_db(self._get_open_for_slot_sync, slot.slot_id)
        except Exception as exc:
            raise RuntimeError(
                f"Impossible de récupérer les positions ouvertes du slot '{slot.slot_id}' : {exc}"
            ) from exc
        return [self._from_row(r) for r in rows]

    async def get_open_trade_by_slot(
        self,
        *,
        slot: Slot,
    ) -> Trade | None:
        """Retourne la première position ouverte appartenant au slot."""
        trades = await self.get_open_trades_for_slot(slot=slot)
        return trades[0] if trades else None

    async def all(self) -> list[Trade]:
        """Retourne tous les trades persistés."""
        await self._ensure_initialized()
        try:
            async with self._db_lock:
                rows = await self._run_db(self._all_sync)
        except Exception as exc:
            raise RuntimeError(f"Impossible de récupérer tous les trades : {exc}") from exc
        return [self._from_row(r) for r in rows]

    async def delete(
        self,
        *,
        trade_id: str,
    ) -> None:
        """Supprime un trade à partir de son identifiant."""
        if not trade_id or not str(trade_id).strip():
            raise ValueError("trade_id invalide ou vide.")
        await self._ensure_initialized()

        clean_id = str(trade_id).strip()
        try:
            async with self._db_lock:
                await self._run_db(self._delete_sync, clean_id)
        except Exception as exc:
            raise RuntimeError(f"Impossible de supprimer le trade id='{clean_id}' : {exc}") from exc

    async def open_trades(self) -> list[Trade]:
        """Retourne toutes les positions ouvertes sur l'ensemble des slots."""
        await self._ensure_initialized()
        try:
            async with self._db_lock:
                rows = await self._run_db(self._open_trades_sync)
        except Exception as exc:
            raise RuntimeError(f"Impossible de récupérer les positions ouvertes : {exc}") from exc
        return [self._from_row(r) for r in rows]

    async def count_executed_trades_for_slot(
        self,
        *,
        slot: Slot,
    ) -> int:
        """Compte le nombre total de trades réellement exécutés (OPEN ou CLOSED) pour un slot."""
        await self._ensure_initialized()
        try:
            async with self._db_lock:
                return await self._run_db(self._count_executed_for_slot_sync, slot.slot_id)
        except Exception as exc:
            raise RuntimeError(
                f"Impossible de compter les trades exécutés pour le slot '{slot.slot_id}' : {exc}"
            ) from exc

    async def upsert_trade_journal(
        self,
        *,
        trade: Trade,
        _enqueue_on_failure: bool = True,
    ) -> bool:
        """
        Compatibilité d'interface : en SQLite WAL local, la table `trades` conserve
        directement l'intégralité des colonnes financières et de journalisation.
        """
        if trade.slot.trading_mode not in (TradingEnvironment.DEMO, TradingEnvironment.LIVE):
            return False
        if trade.id is None or not str(trade.id).strip():
            return False
        await self._ensure_initialized()
        async with self._db_lock:
            return await self._run_db(self._exists_sync, str(trade.id).strip())

    async def get_closed_trades(
        self,
        *,
        trading_mode: TradingEnvironment | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> list[Trade]:
        """
        Retourne la liste des trades clôturés (CLOSED), optionnellement filtrés par
        environnement, triés par ordre antéchronologique déterministe.
        """
        if trading_mode == TradingEnvironment.PAPER:
            return []
        await self._ensure_initialized()
        mode_val = trading_mode.value if trading_mode is not None else None
        try:
            async with self._db_lock:
                rows = await self._run_db(self._get_closed_sync, mode_val, limit, offset)
        except Exception as exc:
            raise RuntimeError(f"Impossible de récupérer les trades clôturés : {exc}") from exc
        return [self._from_row(r) for r in rows]

    async def get_realized_pnl(
        self,
        *,
        trading_mode: TradingEnvironment | None = None,
    ) -> float:
        """Calcule avec précision Decimal la somme du PnL réalisé pour les trades clôturés."""
        if trading_mode == TradingEnvironment.PAPER:
            return 0.0
        await self._ensure_initialized()
        mode_val = trading_mode.value if trading_mode is not None else None
        try:
            async with self._db_lock:
                return await self._run_db(self._get_realized_pnl_sync, mode_val)
        except Exception as exc:
            raise RuntimeError(f"Impossible de calculer le PnL réalisé : {exc}") from exc
