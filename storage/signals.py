"""
storage/signals.py

Repository SQLite WAL transactionnel pour la persistance locale des signaux SMC/ICT
dans `data/trading_state.db` (Étape 4 — Migration SQLite WAL).

Garanties :
1. Zéro dépendance à Supabase et exécution asynchrone non bloquante via
   `ThreadPoolExecutor(max_workers=1)` + transactions `BEGIN IMMEDIATE`.
2. Respect strict de l'immutabilité de `Signal` (`@dataclass(slots=True, frozen=True)`).
3. Sérialisation récursive exacte des dataclasses, `Decimal` (en `TEXT`), `datetime` UTC
   et `Enum` (`SignalStatus`, `Bias`, `TradeSide`, `itc.models.Zone`, etc.).
4. Reconstruction fidèle des deux modèles de zone :
   - `itc.models.PremiumDiscountResult` (utilisé par `Strategy_1`)
   - `strategy.models.PremiumDiscountZone`
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import fields, is_dataclass
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum
import json
import logging
import math
from pathlib import Path
import sqlite3
from typing import Any, Callable, TypeVar
from uuid import uuid4

from config.settings import (
    TRADING_STATE_SQLITE_BUSY_TIMEOUT_MS,
    TRADING_STATE_SQLITE_PATH,
)
from itc.models import (
    PremiumDiscountResult,
    Zone as ItcZone,
)
from storage.trades import (
    ensure_trading_state_schema,
    validate_trading_state_db_path,
)
from strategy.models import (
    Bias,
    BosEvent,
    FvgEvent,
    MssEvent,
    PremiumDiscountZone,
    Signal,
    SignalStatus,
    SweepEvent,
    TradePlan,
    TradeSide,
)

_T = TypeVar("_T")

logger = logging.getLogger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _normalize_iso_utc(raw: str | datetime | None) -> str:
    if raw is None:
        return _utc_now_iso()
    if isinstance(raw, datetime):
        dt = raw.replace(tzinfo=timezone.utc) if raw.tzinfo is None else raw.astimezone(timezone.utc)
        return dt.isoformat()
    txt = str(raw).strip()
    if not txt:
        return _utc_now_iso()
    try:
        dt = datetime.fromisoformat(txt)
        dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
        return dt.isoformat()
    except ValueError:
        return txt


def _serialize_recursive(obj: Any) -> Any:
    """
    Convertit récursivement dataclasses, Enum, Decimal et datetime en structures
    JSON déterministes sans perte de précision Decimal ni mutation de l'objet source.
    """
    if obj is None or isinstance(obj, (bool, int, str)):
        return obj
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ValueError(f"Valeur float non finie interdite dans Signal : {obj!r}")
        return obj
    if isinstance(obj, Decimal):
        if not obj.is_finite():
            raise ValueError(f"Valeur Decimal non finie interdite dans Signal : {obj!r}")
        return {"__decimal__": str(obj)}
    if isinstance(obj, datetime):
        dt = obj.replace(tzinfo=timezone.utc) if obj.tzinfo is None else obj.astimezone(timezone.utc)
        return {"__datetime__": dt.isoformat()}
    if isinstance(obj, Enum):
        return obj.value
    if is_dataclass(obj) and not isinstance(obj, type):
        return {
            f.name: _serialize_recursive(getattr(obj, f.name))
            for f in fields(obj)
        }
    if isinstance(obj, dict):
        return {str(k): _serialize_recursive(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_serialize_recursive(item) for item in obj]
    raise TypeError(f"Type non sérialisable dans SignalRepository : {type(obj).__name__}")


def _deserialize_recursive(obj: Any) -> Any:
    """Restaure récursivement les marqueurs `Decimal` et `datetime` UTC depuis JSON."""
    if isinstance(obj, dict):
        if len(obj) == 1 and "__decimal__" in obj:
            return Decimal(str(obj["__decimal__"]))
        if len(obj) == 1 and "__datetime__" in obj:
            dt = datetime.fromisoformat(str(obj["__datetime__"]))
            return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
        return {k: _deserialize_recursive(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_deserialize_recursive(item) for item in obj]
    return obj


class SignalRepository:
    """
    Responsable du stockage SQLite WAL local et de la lecture déterministe des signaux SMC/ICT.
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

    @property
    def sqlite_path(self) -> str:
        return self._sqlite_path

    @property
    def is_open(self) -> bool:
        return self._conn is not None

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("SignalRepository SQLite n'est pas initialisé.")
        return self._conn

    async def _run_db(self, fn: Callable[..., _T], *args: Any) -> _T:
        if self._executor is None:
            raise RuntimeError("SignalRepository executor non initialisé.")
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
        logger.info("SignalRepository SQLite initialisé (mode=%s, path=%s).", mode, self._sqlite_path)

    async def initialize(self) -> None:
        """Initialise la connexion SQLite WAL et garantit le schéma non destructif."""
        async with self._db_lock:
            if self._conn is not None:
                return
            if self._executor is None:
                self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sqlite-signals")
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
    # Sérialisation & Désérialisation
    # ==========================================================

    @staticmethod
    def _dump_submodel(obj: Any | None) -> str | None:
        if obj is None:
            return None
        return json.dumps(_serialize_recursive(obj), ensure_ascii=False)

    @staticmethod
    def _load_premium_discount(
        raw_json: str | None,
    ) -> PremiumDiscountZone | PremiumDiscountResult | None:
        if not raw_json:
            return None
        data = _deserialize_recursive(json.loads(raw_json))
        if not isinstance(data, dict):
            return None

        # Cas 1 : itc.models.PremiumDiscountResult (utilisé par Strategy_1)
        if "spot_high" in data or "spot_zone" in data or "futures_zone" in data:
            pd_data = dict(data)
            if "spot_zone" in pd_data and isinstance(pd_data["spot_zone"], str):
                pd_data["spot_zone"] = ItcZone(pd_data["spot_zone"])
            if "futures_zone" in pd_data and isinstance(pd_data["futures_zone"], str):
                pd_data["futures_zone"] = ItcZone(pd_data["futures_zone"])
            return PremiumDiscountResult(**pd_data)

        # Cas 2 : strategy.models.PremiumDiscountZone
        return PremiumDiscountZone(**data)

    @staticmethod
    def _load_directional_event(raw_json: str | None, cls: type[Any]) -> Any | None:
        if not raw_json:
            return None
        data = _deserialize_recursive(json.loads(raw_json))
        if not isinstance(data, dict):
            return None
        d = dict(data)
        if "direction" in d and isinstance(d["direction"], str):
            d["direction"] = Bias(d["direction"])
        return cls(**d)

    @staticmethod
    def _load_trade_plan(raw_json: str | None) -> TradePlan | None:
        if not raw_json:
            return None
        data = _deserialize_recursive(json.loads(raw_json))
        if not isinstance(data, dict):
            return None
        tp = dict(data)
        if "side" in tp and isinstance(tp["side"], str):
            tp["side"] = TradeSide(tp["side"])
        return TradePlan(**tp)

    def _build_row_params(
        self,
        *,
        signal: Signal,
        signal_id: str,
        slot_id: str | None,
        symbol: str | None,
        created_at_iso: str,
    ) -> dict[str, Any]:
        status_val = signal.status.value if isinstance(signal.status, Enum) else str(signal.status)
        spot_val = signal.spot_bias.value if isinstance(signal.spot_bias, Enum) else str(signal.spot_bias)
        fut_val = signal.futures_bias.value if isinstance(signal.futures_bias, Enum) else str(signal.futures_bias)

        return {
            "id": signal_id,
            "slot_id": str(slot_id).strip() if slot_id else None,
            "symbol": str(symbol).strip().upper() if symbol else None,
            "strategy": str(signal.strategy),
            "status": status_val,
            "spot_bias": spot_val,
            "futures_bias": fut_val,
            "premium_discount_json": self._dump_submodel(signal.premium_discount),
            "sweep_json": self._dump_submodel(signal.sweep),
            "mss_json": self._dump_submodel(signal.mss),
            "fvg_json": self._dump_submodel(signal.fvg),
            "bos_json": self._dump_submodel(signal.bos),
            "trade_plan_json": self._dump_submodel(signal.trade_plan),
            "reason": signal.reason,
            "created_at": created_at_iso,
        }

    def _from_row(self, row: sqlite3.Row) -> Signal:
        pd_obj = self._load_premium_discount(row["premium_discount_json"])
        return Signal(
            strategy=str(row["strategy"]),
            status=SignalStatus(str(row["status"])),
            spot_bias=Bias(str(row["spot_bias"])),
            futures_bias=Bias(str(row["futures_bias"])),
            reason=str(row["reason"]) if row["reason"] is not None else "",
            premium_discount=pd_obj,  # type: ignore[arg-type]
            sweep=self._load_directional_event(row["sweep_json"], SweepEvent),
            mss=self._load_directional_event(row["mss_json"], MssEvent),
            fvg=self._load_directional_event(row["fvg_json"], FvgEvent),
            bos=self._load_directional_event(row["bos_json"], BosEvent),
            trade_plan=self._load_trade_plan(row["trade_plan_json"]),
            id=str(row["id"]),
            created_at=str(row["created_at"]),
        )

    # ==========================================================
    # Opérations synchrones transactionnelles (ThreadPool)
    # ==========================================================

    def _create_sync(self, params: dict[str, Any]) -> None:
        conn = self._require_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                INSERT INTO signals (
                    id, slot_id, symbol, strategy, status, spot_bias, futures_bias,
                    premium_discount_json, sweep_json, mss_json, fvg_json, bos_json,
                    trade_plan_json, reason, created_at
                ) VALUES (
                    :id, :slot_id, :symbol, :strategy, :status, :spot_bias, :futures_bias,
                    :premium_discount_json, :sweep_json, :mss_json, :fvg_json, :bos_json,
                    :trade_plan_json, :reason, :created_at
                )
                """,
                params,
            )
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    def _get_sync(self, signal_id: str) -> sqlite3.Row | None:
        conn = self._require_conn()
        return conn.execute("SELECT * FROM signals WHERE id = ?", (signal_id,)).fetchone()

    def _all_sync(self) -> list[sqlite3.Row]:
        conn = self._require_conn()
        return conn.execute("SELECT * FROM signals ORDER BY created_at ASC, rowid ASC").fetchall()

    def _recent_sync(self, limit: int) -> list[sqlite3.Row]:
        conn = self._require_conn()
        safe_limit = max(1, int(limit))
        return conn.execute(
            "SELECT * FROM signals ORDER BY created_at DESC, rowid DESC LIMIT ?",
            (safe_limit,),
        ).fetchall()

    def _delete_sync(self, signal_id: str) -> None:
        conn = self._require_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute("DELETE FROM signals WHERE id = ?", (signal_id,))
            conn.execute("COMMIT")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
            raise

    # ==========================================================
    # API Publique Asynchrone
    # ==========================================================

    async def create(
        self,
        *,
        signal: Signal,
        slot_id: str | None = None,
        symbol: str | None = None,
    ) -> str:
        """
        Enregistre un nouveau signal dans SQLite WAL sans muter l'objet `Signal` immuable.
        Retourne l'identifiant UUID persisté.
        """
        await self._ensure_initialized()

        signal_id = (
            str(signal.id).strip()
            if signal.id is not None and str(signal.id).strip()
            else str(uuid4())
        )
        created_iso = _normalize_iso_utc(signal.created_at)
        params = self._build_row_params(
            signal=signal,
            signal_id=signal_id,
            slot_id=slot_id,
            symbol=symbol,
            created_at_iso=created_iso,
        )

        try:
            async with self._db_lock:
                await self._run_db(self._create_sync, params)
        except sqlite3.IntegrityError as exc:
            raise ValueError(f"Doublon ou violation d'intégrité sur le signal id='{signal_id}' : {exc}") from exc
        except Exception as exc:
            raise RuntimeError(f"Impossible d'enregistrer le signal : {exc}") from exc

        return signal_id

    async def get(
        self,
        *,
        signal_id: str,
    ) -> Signal | None:
        """Retourne un signal à partir de son identifiant, ou None."""
        if not signal_id or not str(signal_id).strip():
            raise ValueError("signal_id invalide ou vide.")
        await self._ensure_initialized()

        clean_id = str(signal_id).strip()
        try:
            async with self._db_lock:
                row = await self._run_db(self._get_sync, clean_id)
        except Exception as exc:
            raise RuntimeError("Impossible de récupérer le signal.") from exc

        if row is None:
            return None
        return self._from_row(row)

    async def all(self) -> list[Signal]:
        """Retourne tous les signaux persistés."""
        await self._ensure_initialized()
        try:
            async with self._db_lock:
                rows = await self._run_db(self._all_sync)
        except Exception as exc:
            raise RuntimeError("Impossible de récupérer tous les signaux.") from exc
        return [self._from_row(r) for r in rows]

    async def get_recent_signals(
        self,
        *,
        limit: int = 10,
    ) -> list[Signal]:
        """
        Retourne les derniers signaux enregistrés, triés par ordre antéchronologique déterministe.
        """
        if limit <= 0:
            return []
        await self._ensure_initialized()
        try:
            async with self._db_lock:
                rows = await self._run_db(self._recent_sync, limit)
        except Exception as exc:
            raise RuntimeError("Impossible de récupérer les signaux récents.") from exc
        return [self._from_row(r) for r in rows]

    async def delete(
        self,
        *,
        signal_id: str,
    ) -> None:
        """Supprime un signal à partir de son identifiant."""
        if not signal_id or not str(signal_id).strip():
            raise ValueError("signal_id invalide ou vide.")
        await self._ensure_initialized()

        clean_id = str(signal_id).strip()
        try:
            async with self._db_lock:
                await self._run_db(self._delete_sync, clean_id)
        except Exception as exc:
            raise RuntimeError("Impossible de supprimer le signal.") from exc
