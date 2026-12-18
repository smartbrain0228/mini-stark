from __future__ import annotations

import asyncio
from dataclasses import asdict
from datetime import datetime, timedelta
from decimal import Decimal
from enum import Enum
import logging
from typing import TYPE_CHECKING, Any

from config.capital_profiles import CapitalProfile
from config.leverage_profiles import LeverageProfile
from config.risk_profiles import RiskProfile, RiskType
from config.strategies import STRATEGIES, Strategy
from config.timeframe_profiles import TIMEFRAME_PROFILES, TimeframeProfile
from config.trading_mode import TradingEnvironment
from storage.supabase import SUPABASE
from strategy.models import (
    Trade,
    TradeSide,
    TradeStatus,
)

if TYPE_CHECKING:
    from core.models.slot import Slot

logger = logging.getLogger(__name__)


_OPTIONAL_E5A_COLUMNS = (
    "gross_pnl",
    "net_pnl",
    "roe_percent",
    "entry_fee",
    "exit_fee",
    "exit_reason",
    "pnl_source",
    "exchange_order_id",
    "exchange_close_order_id",
    "exchange_position_id",
    "client_trade_uid",
)


class TradeRepository:
    """
    Responsable du stockage et de la persistance des trades dans Supabase.
    Toutes les opérations d'E/S réseau Supabase sont exécutées de façon non-bloquante
    via asyncio.to_thread afin de préserver l'intégrité de la boucle d'événements asyncio.
    """

    def __init__(self) -> None:
        self._table = "trades"
        self._journal_table = "trade_journal"
        self._outbox: Any | None = None
        self._outbox_initial_backoff_sec: float = 2.0

    def set_outbox(self, outbox: Any | None) -> None:
        """Attache une Outbox SQLite durable pour les opérations DEMO/LIVE."""
        self._outbox = outbox

    @staticmethod
    def _assert_not_paper(trade: Trade) -> None:
        if getattr(getattr(trade, "slot", None), "trading_mode", None) == TradingEnvironment.PAPER:
            raise ValueError(
                "VIOLATION ISOLATION : Un trade PAPER ne doit jamais être enregistré dans la table 'trades'."
            )

    @staticmethod
    def is_missing_column_error(exc: Exception) -> bool:
        err_str = str(exc)
        return "PGRST204" in err_str or "does not exist" in err_str or "Could not find" in err_str

    @staticmethod
    def strip_optional_e5a_columns(record: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in record.items() if k not in _OPTIONAL_E5A_COLUMNS}

    # ==========================================================
    # Conversion
    # ==========================================================

    def _to_record(
        self,
        trade: Trade,
    ) -> dict[str, Any]:
        """
        Convertit un Trade vers un enregistrement Supabase sérialisable.
        """
        record = asdict(trade)
        record["slot_id"] = trade.slot.slot_id
        record["trading_mode"] = trade.slot.trading_mode.value
        record.pop("slot", None)

        # Enums
        if isinstance(trade.side, Enum):
            record["side"] = trade.side.value
        if isinstance(trade.status, Enum):
            record["status"] = trade.status.value

        # Strategy
        if hasattr(trade.strategy, "name"):
            record["strategy"] = trade.strategy.name

        # TimeframeProfile
        if hasattr(trade.timeframe_profile, "name"):
            record["timeframe_profile"] = trade.timeframe_profile.name

        # RiskProfile Enum conversion
        if isinstance(record.get("risk_profile"), dict) and "type" in record["risk_profile"]:
            typ = record["risk_profile"]["type"]
            if isinstance(typ, Enum):
                record["risk_profile"]["type"] = typ.value

        # Decimals, Datetimes, Timedeltas -> types JSON compatibles
        for key, val in list(record.items()):
            if isinstance(val, Decimal):
                record[key] = float(val)
            elif isinstance(val, datetime):
                record[key] = val.isoformat()
            elif isinstance(val, timedelta):
                record[key] = val.total_seconds()

        # Omettre la clé id si None pour permettre la génération PostgreSQL (gen_random_uuid)
        if record.get("id") is None:
            record.pop("id", None)

        return record

    def _from_record(
        self,
        record: dict[str, Any],
    ) -> Trade:
        """
        Reconstruit un objet métier Trade depuis un enregistrement Supabase.
        """
        data = record.copy()

        slot_id = data.pop("slot_id", None)
        if not slot_id:
            raise RuntimeError("Champ 'slot_id' manquant dans l'enregistrement Supabase.")

        trading_mode_value = data.pop("trading_mode", None)
        if not trading_mode_value:
            raise RuntimeError("Champ 'trading_mode' manquant dans l'enregistrement Supabase.")

        try:
            trading_environment = TradingEnvironment(trading_mode_value)
        except ValueError as exc:
            raise RuntimeError(
                f"TradingEnvironment invalide dans Supabase : '{trading_mode_value}'."
            ) from exc

        try:
            from core.slot_registry import get_slot
            slot = get_slot(slot_id)
        except KeyError as exc:
            raise RuntimeError(f"Slot inconnu dans Supabase : '{slot_id}'.") from exc

        if trading_environment is not slot.trading_mode:
            raise RuntimeError(
                f"Incohérence entre le slot '{slot_id}' ({slot.trading_mode.value}) "
                f"et son environnement dans Supabase ({trading_environment.value})."
            )

        # Enums
        if "side" in data and isinstance(data["side"], str):
            data["side"] = TradeSide(data["side"])

        if "status" in data and isinstance(data["status"], str):
            data["status"] = TradeStatus(data["status"])

        # Strategy
        if "strategy" in data and isinstance(data["strategy"], str):
            found_strat = None
            for strat in STRATEGIES:
                if strat.name == data["strategy"]:
                    found_strat = strat
                    break
            data["strategy"] = found_strat or Strategy(
                id=99,
                code=data["strategy"].lower(),
                name=data["strategy"],
                description="Reconstruit depuis Supabase",
            )
        elif "strategy" in data and isinstance(data["strategy"], dict):
            data["strategy"] = Strategy(**data["strategy"])

        # TimeframeProfile
        if "timeframe_profile" in data and isinstance(data["timeframe_profile"], str):
            found_tfp = None
            for tfp in TIMEFRAME_PROFILES:
                if tfp.name == data["timeframe_profile"]:
                    found_tfp = tfp
                    break
            data["timeframe_profile"] = found_tfp or TimeframeProfile(
                id=99,
                name=data["timeframe_profile"],
                htf="1h",
                ltf="5m",
            )
        elif "timeframe_profile" in data and isinstance(data["timeframe_profile"], dict):
            data["timeframe_profile"] = TimeframeProfile(**data["timeframe_profile"])

        # Profiles
        if "capital_profile" in data and isinstance(data["capital_profile"], dict):
            data["capital_profile"] = CapitalProfile(**data["capital_profile"])

        if "risk_profile" in data and isinstance(data["risk_profile"], dict):
            rp_dict = data["risk_profile"].copy()
            if "type" in rp_dict and isinstance(rp_dict["type"], str):
                rp_dict["type"] = RiskType(rp_dict["type"])
            data["risk_profile"] = RiskProfile(**rp_dict)

        if "leverage_profile" in data and isinstance(data["leverage_profile"], dict):
            data["leverage_profile"] = LeverageProfile(**data["leverage_profile"])

        # Decimals
        decimal_fields = (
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
        for field in decimal_fields:
            if field in data and data[field] is not None and not isinstance(data[field], Decimal):
                data[field] = Decimal(str(data[field]))

        # Datetimes (normalisés UTC)
        for dt_field in ("created_at", "closed_at"):
            if dt_field in data and isinstance(data[dt_field], str):
                dt_val = datetime.fromisoformat(data[dt_field])
                if dt_val.tzinfo is None:
                    from datetime import timezone
                    dt_val = dt_val.replace(tzinfo=timezone.utc)
                data[dt_field] = dt_val

        # Timedeltas
        if "analysis_time" in data and isinstance(data["analysis_time"], (int, float)):
            data["analysis_time"] = timedelta(seconds=data["analysis_time"])
        if "execution_time" in data and isinstance(data["execution_time"], (int, float)):
            data["execution_time"] = timedelta(seconds=data["execution_time"])

        return Trade(
            slot=slot,
            **data,
        )

    # ==========================================================
    # CRUD & Persistance Non-Bloquante
    # ==========================================================

    async def create(
        self,
        *,
        trade: Trade,
    ) -> Trade:
        """
        Enregistre un nouveau trade dans Supabase.
        Récupère l'identifiant généré par la base de données et l'affecte
        à l'objet Trade en mémoire de manière non-bloquante.

        Raises:
            ValueError: Si le trade possède déjà un identifiant ou est invalide.
            RuntimeError: Si l'insertion échoue, retourne une réponse vide ou invalide.
        """
        if trade.id is not None and str(trade.id).strip():
            raise ValueError(
                f"Impossible de créer un trade possédant déjà un identifiant (id='{trade.id}'). "
                "Pour modifier un trade existant, utilisez update()."
            )
        self._assert_not_paper(trade)

        if getattr(trade, "client_trade_uid", None) is None:
            from uuid import uuid4
            trade.client_trade_uid = str(uuid4())

        record = self._to_record(trade)
        record.pop("id", None)

        outbox_event_id: str | None = None
        if self._outbox is not None:
            try:
                outbox_event_id = await self._outbox.enqueue_event(
                    client_trade_uid=trade.client_trade_uid,
                    trading_mode=trade.slot.trading_mode.value,
                    event_type="CREATE",
                    payload={"trade_record": record},
                )
            except Exception as ob_exc:
                logger.error("[TradeRepository] Échec écriture Outbox CREATE : %s", ob_exc)

        trade_label = f"[{trade.symbol} {getattr(trade.side, 'value', trade.side)}]"
        try:
            query = (
                SUPABASE.client
                .table(self._table)
                .insert(record)
            )
            result = await asyncio.to_thread(query.execute)
        except Exception as exc:
            err_str = str(exc)
            if "PGRST204" in err_str or "does not exist" in err_str or "Could not find" in err_str:
                fallback_record = {
                    k: v for k, v in record.items()
                    if k not in _OPTIONAL_E5A_COLUMNS
                }
                try:
                    result = await asyncio.to_thread(
                        SUPABASE.client.table(self._table).insert(fallback_record).execute
                    )
                except Exception as exc2:
                    if outbox_event_id is not None and self._outbox is not None:
                        await self._outbox.mark_retry(event_id=outbox_event_id, error=str(exc2), backoff_sec=self._outbox_initial_backoff_sec)
                        logger.warning("[TradeRepository] Création différée via Outbox (%s) : %s", trade_label, exc2)
                        return trade
                    raise RuntimeError(
                        f"Erreur réseau ou Supabase lors de la création du trade {trade_label} : {exc2}"
                    ) from exc2
            else:
                if outbox_event_id is not None and self._outbox is not None:
                    await self._outbox.mark_retry(event_id=outbox_event_id, error=str(exc), backoff_sec=self._outbox_initial_backoff_sec)
                    logger.warning("[TradeRepository] Création différée via Outbox (%s) : %s", trade_label, exc)
                    return trade
                raise RuntimeError(
                    f"Erreur réseau ou Supabase lors de la création du trade {trade_label} : {exc}"
                ) from exc

        if result is None or getattr(result, "data", None) is None:
            raise RuntimeError(
                f"Échec de création du trade {trade_label} : aucune donnée reçue de Supabase."
            )

        if not isinstance(result.data, list) or len(result.data) == 0:
            raise RuntimeError(
                f"Échec de création du trade {trade_label} : réponse vide retournée par Supabase "
                "(aucun enregistrement inséré)."
            )

        row = result.data[0]
        if not isinstance(row, dict) or "id" not in row or not row["id"]:
            raise RuntimeError(
                f"Échec de création du trade {trade_label} : l'identifiant 'id' est manquant "
                "ou invalide dans la réponse Supabase."
            )

        generated_id = str(row["id"]).strip()
        if not generated_id:
            raise RuntimeError(
                f"Échec de création du trade {trade_label} : l'identifiant retourné est vide."
            )

        # Affectation formelle de l'identifiant confirmé par la base à l'objet métier
        trade.id = generated_id

        if outbox_event_id is not None and self._outbox is not None:
            try:
                await self._outbox.mark_synced(
                    event_id=outbox_event_id,
                    client_trade_uid=trade.client_trade_uid,
                    supabase_trade_id=generated_id,
                )
            except Exception:
                pass

        # Synchronisation éventuelle de created_at si généré côté base
        if trade.created_at is None and row.get("created_at"):
            try:
                trade.created_at = datetime.fromisoformat(row["created_at"])
            except Exception:
                pass

        logger.info(
            f"Trade {trade_label} créé et persisté avec succès dans Supabase (id='{trade.id}')."
        )
        return trade

    async def update(
        self,
        *,
        trade: Trade,
    ) -> Trade:
        """
        Met à jour un trade existant dans Supabase de manière non-bloquante.

        Raises:
            ValueError: Si le trade ne possède pas d'identifiant valide.
            RuntimeError: Si la mise à jour échoue ou si aucun enregistrement ne correspond.
        """
        self._assert_not_paper(trade)

        if getattr(trade, "client_trade_uid", None) is None:
            from uuid import uuid4
            trade.client_trade_uid = str(uuid4())

        # Si trade.id est absent mais l'Outbox est attachée, tenter de résoudre ou différer via Outbox
        if (trade.id is None or not str(trade.id).strip()) and self._outbox is not None:
            mapped_id = await self._outbox.get_mapped_trade_id(trade.client_trade_uid)
            if mapped_id:
                trade.id = mapped_id
            else:
                rec = self._to_record(trade)
                rec.pop("id", None)
                ev_type = "CLOSE" if trade.status == TradeStatus.CLOSED else "UPDATE"
                j_rec = self._to_journal_record(trade) if trade.status == TradeStatus.CLOSED else {}
                await self._outbox.enqueue_event(
                    client_trade_uid=trade.client_trade_uid,
                    trading_mode=trade.slot.trading_mode.value,
                    event_type=ev_type,
                    payload={"trade_record": rec, "journal_record": j_rec},
                )
                return trade

        if trade.id is None or not str(trade.id).strip():
            raise ValueError(
                "Impossible de mettre à jour un trade sans identifiant ('trade.id' manquant ou vide)."
            )

        trade_id = str(trade.id).strip()
        record = self._to_record(trade)
        # Ne pas muter la clé primaire dans le payload de mise à jour
        record.pop("id", None)

        outbox_event_id: str | None = None
        if self._outbox is not None:
            try:
                ev_type = "CLOSE" if trade.status == TradeStatus.CLOSED else "UPDATE"
                j_rec = self._to_journal_record(trade) if trade.status == TradeStatus.CLOSED else {}
                outbox_event_id = await self._outbox.enqueue_event(
                    client_trade_uid=trade.client_trade_uid,
                    trading_mode=trade.slot.trading_mode.value,
                    event_type=ev_type,
                    payload={"trade_record": record, "journal_record": j_rec, "source_trade_id": trade_id},
                    supabase_trade_id=trade_id,
                )
            except Exception as ob_exc:
                logger.error("[TradeRepository] Échec écriture Outbox %s : %s", ev_type, ob_exc)

        try:
            query = (
                SUPABASE.client
                .table(self._table)
                .update(record)
                .eq("id", trade_id)
            )
            result = await asyncio.to_thread(query.execute)
        except Exception as exc:
            err_str = str(exc)
            if "PGRST204" in err_str or "does not exist" in err_str or "Could not find" in err_str:
                fallback_record = {
                    k: v for k, v in record.items()
                    if k not in _OPTIONAL_E5A_COLUMNS
                }
                try:
                    result = await asyncio.to_thread(
                        SUPABASE.client.table(self._table).update(fallback_record).eq("id", trade_id).execute
                    )
                except Exception as exc2:
                    if outbox_event_id is not None and self._outbox is not None:
                        await self._outbox.mark_retry(event_id=outbox_event_id, error=str(exc2), backoff_sec=self._outbox_initial_backoff_sec)
                        logger.warning("[TradeRepository] Mise à jour différée via Outbox (id=%s) : %s", trade_id, exc2)
                        return trade
                    raise RuntimeError(
                        f"Erreur réseau ou Supabase lors de la mise à jour du trade id='{trade_id}' : {exc2}"
                    ) from exc2
            else:
                if outbox_event_id is not None and self._outbox is not None:
                    await self._outbox.mark_retry(event_id=outbox_event_id, error=str(exc), backoff_sec=self._outbox_initial_backoff_sec)
                    logger.warning("[TradeRepository] Mise à jour différée via Outbox (id=%s) : %s", trade_id, exc)
                    return trade
                raise RuntimeError(
                    f"Erreur réseau ou Supabase lors de la mise à jour du trade id='{trade_id}' : {exc}"
                ) from exc

        if result is None or getattr(result, "data", None) is None:
            raise RuntimeError(
                f"Échec de mise à jour du trade id='{trade_id}' : aucune réponse de Supabase."
            )

        if not isinstance(result.data, list) or len(result.data) == 0:
            raise RuntimeError(
                f"Échec de mise à jour : aucun trade trouvé avec l'id '{trade_id}' dans Supabase."
            )

        logger.debug(f"Trade id='{trade_id}' mis à jour avec succès dans Supabase.")

        journal_ok = True
        if trade.status == TradeStatus.CLOSED:
            journal_ok = await self.upsert_trade_journal(
                trade=trade,
                _enqueue_on_failure=(outbox_event_id is None),
            )

        if outbox_event_id is not None and self._outbox is not None:
            if journal_ok:
                try:
                    await self._outbox.mark_synced(
                        event_id=outbox_event_id,
                        client_trade_uid=trade.client_trade_uid,
                        supabase_trade_id=trade_id,
                    )
                except Exception:
                    pass
            else:
                try:
                    await self._outbox.mark_retry(
                        event_id=outbox_event_id,
                        error="RPC upsert_trade_journal_safe failed",
                        backoff_sec=self._outbox_initial_backoff_sec,
                    )
                except Exception:
                    pass

        return trade

    async def get(
        self,
        *,
        trade_id: str,
    ) -> Trade | None:
        """
        Retourne un Trade à partir de son identifiant.
        """
        if not trade_id or not str(trade_id).strip():
            raise ValueError("trade_id invalide ou vide.")

        clean_id = str(trade_id).strip()
        try:
            query = (
                SUPABASE.client
                .table(self._table)
                .select("*")
                .eq("id", clean_id)
                .single()
            )
            result = await asyncio.to_thread(query.execute)
        except Exception as exc:
            raise RuntimeError(
                f"Impossible de récupérer le trade id='{clean_id}' : {exc}"
            ) from exc

        if not result or not getattr(result, "data", None):
            return None

        return self._from_record(result.data)

    async def get_open_trades_for_slot(
        self,
        *,
        slot: Slot,
    ) -> list[Trade]:
        """
        Retourne toutes les positions ouvertes appartenant à un slot.
        """
        try:
            query = (
                SUPABASE.client
                .table(self._table)
                .select("*")
                .eq("slot_id", slot.slot_id)
                .eq("status", TradeStatus.OPEN.value)
            )
            result = await asyncio.to_thread(query.execute)
        except Exception as exc:
            raise RuntimeError(
                f"Impossible de récupérer les positions ouvertes du slot '{slot.slot_id}' : {exc}"
            ) from exc

        return [
            self._from_record(row)
            for row in (result.data or [])
        ]

    async def get_open_trade_by_slot(
        self,
        *,
        slot: Slot,
    ) -> Trade | None:
        """
        Retourne la première position ouverte appartenant au slot.
        """
        trades = await self.get_open_trades_for_slot(slot=slot)
        return trades[0] if trades else None

    async def all(
        self,
    ) -> list[Trade]:
        """
        Retourne tous les trades persistés.
        """
        try:
            query = (
                SUPABASE.client
                .table(self._table)
                .select("*")
            )
            result = await asyncio.to_thread(query.execute)
        except Exception as exc:
            raise RuntimeError(
                f"Impossible de récupérer tous les trades : {exc}"
            ) from exc

        return [
            self._from_record(row)
            for row in (result.data or [])
        ]

    async def delete(
        self,
        *,
        trade_id: str,
    ) -> None:
        """
        Supprime un trade à partir de son identifiant.
        """
        if not trade_id or not str(trade_id).strip():
            raise ValueError("trade_id invalide ou vide.")

        clean_id = str(trade_id).strip()
        try:
            query = (
                SUPABASE.client
                .table(self._table)
                .delete()
                .eq("id", clean_id)
            )
            await asyncio.to_thread(query.execute)
        except Exception as exc:
            raise RuntimeError(
                f"Impossible de supprimer le trade id='{clean_id}' : {exc}"
            ) from exc

    async def open_trades(
        self,
    ) -> list[Trade]:
        """
        Retourne toutes les positions ouvertes sur l'ensemble des slots.
        """
        try:
            query = (
                SUPABASE.client
                .table(self._table)
                .select("*")
                .eq("status", TradeStatus.OPEN.value)
            )
            result = await asyncio.to_thread(query.execute)
        except Exception as exc:
            raise RuntimeError(
                f"Impossible de récupérer les positions ouvertes : {exc}"
            ) from exc

        return [
            self._from_record(row)
            for row in (result.data or [])
        ]

    async def count_executed_trades_for_slot(
        self,
        *,
        slot: Slot,
    ) -> int:
        """
        Compte le nombre total de trades réellement exécutés (OPEN ou CLOSED)
        pour un slot donné dans Supabase.
        """
        try:
            query = (
                SUPABASE.client
                .table(self._table)
                .select("id", count="exact")
                .eq("slot_id", slot.slot_id)
                .in_(
                    "status",
                    [
                        TradeStatus.OPEN.value,
                        TradeStatus.CLOSED.value,
                    ],
                )
            )
            result = await asyncio.to_thread(query.execute)
        except Exception as exc:
            raise RuntimeError(
                f"Impossible de compter les trades exécutés pour le slot '{slot.slot_id}' : {exc}"
            ) from exc

        if result is None:
            return 0

        if getattr(result, "count", None) is not None:
            return int(result.count)

        return len(result.data) if getattr(result, "data", None) else 0

    @staticmethod
    def _to_journal_record(trade: Trade) -> dict[str, Any]:
        """Convertit un Trade clôturé DEMO/LIVE en enregistrement pour `trade_journal`."""
        from datetime import timezone

        def _num(val: Any) -> float | None:
            return float(val) if val is not None else None

        def _dt_iso(dt: datetime | None) -> str | None:
            if dt is None:
                return None
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = dt.astimezone(timezone.utc)
            return dt.isoformat()

        opened_dt = trade.created_at
        closed_dt = trade.closed_at
        duration_sec: float | None = None
        if opened_dt is not None and closed_dt is not None:
            o = opened_dt.replace(tzinfo=timezone.utc) if opened_dt.tzinfo is None else opened_dt.astimezone(timezone.utc)
            c = closed_dt.replace(tzinfo=timezone.utc) if closed_dt.tzinfo is None else closed_dt.astimezone(timezone.utc)
            duration_sec = max(0.0, (c - o).total_seconds())

        net_val = getattr(trade, "net_pnl", None)
        if net_val is None and getattr(trade, "pnl_source", None) == "EXCHANGE_CONFIRMED":
            net_val = trade.pnl
        gross_val = getattr(trade, "gross_pnl", None)
        ref_pnl = net_val if net_val is not None else (trade.pnl if trade.pnl is not None else gross_val)
        result_label: str | None = None
        if ref_pnl is not None:
            ref_d = Decimal(str(ref_pnl))
            if ref_d > Decimal("0"):
                result_label = "WIN"
            elif ref_d < Decimal("0"):
                result_label = "LOSS"
            else:
                result_label = "BREAKEVEN"

        lev_val = getattr(getattr(trade, "leverage_profile", None), "value", None)
        if lev_val is None:
            lev_val = getattr(getattr(trade, "leverage_profile", None), "max_leverage", None)

        strat_name = getattr(getattr(trade, "strategy", None), "name", None)
        now_iso = datetime.now(timezone.utc).isoformat()

        return {
            "trading_mode": trade.slot.trading_mode.value,
            "source_trade_id": str(trade.id).strip() if trade.id is not None else "",
            "slot_id": trade.slot.slot_id,
            "exchange": "BYBIT",
            "market_type": "FUTURES",
            "symbol": trade.symbol,
            "side": trade.side.value if isinstance(trade.side, Enum) else str(trade.side),
            "strategy": strat_name,
            "entry_price": float(trade.entry_price),
            "exit_price": _num(trade.exit_price),
            "quantity": float(trade.quantity),
            "leverage": int(lev_val) if lev_val is not None else None,
            "initial_stop_loss": _num(trade.initial_stop_loss),
            "final_stop_loss": _num(trade.stop_loss),
            "take_profit": _num(trade.take_profit),
            "entry_fee": _num(getattr(trade, "entry_fee", None)),
            "exit_fee": _num(getattr(trade, "exit_fee", None)),
            "fees": _num(trade.fees),
            "gross_pnl": _num(gross_val),
            "net_pnl": _num(net_val),
            "pnl_percent": _num(trade.pnl_percent),
            "roe_percent": _num(getattr(trade, "roe_percent", None)),
            "risk_reward": _num(trade.reward_risk_ratio),
            "exit_reason": getattr(trade, "exit_reason", None),
            "pnl_source": getattr(trade, "pnl_source", None),
            "result": result_label,
            "opened_at": _dt_iso(opened_dt),
            "closed_at": _dt_iso(closed_dt),
            "trade_duration_sec": duration_sec,
            "exchange_order_id": getattr(trade, "exchange_order_id", None),
            "exchange_close_order_id": getattr(trade, "exchange_close_order_id", None),
            "exchange_position_id": getattr(trade, "exchange_position_id", None),
            "client_trade_uid": getattr(trade, "client_trade_uid", None),
            "synced_at": now_iso,
            "updated_at": now_iso,
        }

    async def upsert_trade_journal(
        self,
        *,
        trade: Trade,
        _enqueue_on_failure: bool = True,
    ) -> bool:
        """
        Centralise de manière atomique, idempotente et non bloquante un trade clôturé DEMO/LIVE
        via la fonction RPC PostgreSQL `upsert_trade_journal_safe`.
        Ne fait aucun fallback silencieux vers un upsert Python non atomique :
        en cas d'erreur, l'événement est conservé dans l'Outbox pour reprise.
        """
        if trade.slot.trading_mode not in (TradingEnvironment.DEMO, TradingEnvironment.LIVE):
            return False

        if trade.id is None or not str(trade.id).strip():
            uid = getattr(trade, "client_trade_uid", None)
            if self._outbox is not None and uid:
                mapped = await self._outbox.get_mapped_trade_id(uid)
                if mapped:
                    trade.id = mapped
            if trade.id is None or not str(trade.id).strip():
                if _enqueue_on_failure and self._outbox is not None and uid:
                    j_rec = self._to_journal_record(trade) if trade.id else {}
                    await self._outbox.enqueue_event(
                        client_trade_uid=uid,
                        trading_mode=trade.slot.trading_mode.value,
                        event_type="JOURNAL_UPSERT",
                        payload={"journal_record": j_rec, "trade_record": self._to_record(trade)},
                    )
                return False

        payload = self._to_journal_record(trade)
        mode_val = payload["trading_mode"]
        source_id = payload["source_trade_id"]

        try:
            rpc_q = SUPABASE.client.rpc("upsert_trade_journal_safe", {"payload": payload})
            await asyncio.to_thread(rpc_q.execute)
            return True
        except Exception as exc:
            logger.error(
                "[TradeRepository] Échec RPC upsert_trade_journal_safe (non bloquant) "
                "(mode=%s, source_trade_id=%s) : %s",
                mode_val,
                source_id,
                exc,
            )
            if _enqueue_on_failure and self._outbox is not None:
                uid = getattr(trade, "client_trade_uid", None) or source_id
                try:
                    await self._outbox.enqueue_event(
                        client_trade_uid=uid,
                        trading_mode=mode_val,
                        event_type="JOURNAL_UPSERT",
                        payload={"journal_record": payload, "source_trade_id": source_id},
                        supabase_trade_id=source_id,
                    )
                except Exception as ob_exc:
                    logger.error("[TradeRepository] Échec mise en Outbox JOURNAL_UPSERT : %s", ob_exc)
            return False

    async def get_closed_trades(
        self,
        *,
        trading_mode: TradingEnvironment | None = None,
        limit: int | None = None,
        offset: int = 0,
    ) -> list[Trade]:
        """
        Retourne la liste des trades clôturés (CLOSED), optionnellement filtrés par environnement (DEMO / LIVE),
        avec ordre déterministe (closed_at DESC, id DESC) et pagination explicite.
        """
        try:
            def _build_base():
                q = (
                    SUPABASE.client
                    .table(self._table)
                    .select("*")
                    .eq("status", TradeStatus.CLOSED.value)
                )
                if trading_mode is not None:
                    q = q.eq("trading_mode", trading_mode.value)
                if hasattr(q, "order"):
                    q = q.order("closed_at", desc=True).order("id", desc=True)
                return q

            if limit is not None:
                q = _build_base()
                if hasattr(q, "range"):
                    q = q.range(max(0, int(offset)), max(0, int(offset)) + max(1, int(limit)) - 1)
                result = await asyncio.to_thread(q.execute)
                rows = (result.data or []) if result else []
                return [self._from_record(row) for row in rows]

            page_size = 1000
            cur_offset = max(0, int(offset))
            all_rows: list[dict[str, Any]] = []
            while True:
                q = _build_base()
                has_range = hasattr(q, "range")
                if has_range:
                    q = q.range(cur_offset, cur_offset + page_size - 1)
                result = await asyncio.to_thread(q.execute)
                batch = (result.data or []) if result else []
                all_rows.extend(batch)
                if not has_range or len(batch) < page_size:
                    break
                cur_offset += page_size

            return [self._from_record(row) for row in all_rows]
        except Exception as exc:
            raise RuntimeError(
                f"Impossible de récupérer les trades clôturés : {exc}"
            ) from exc

    async def get_realized_pnl(
        self,
        *,
        trading_mode: TradingEnvironment | None = None,
    ) -> float:
        """
        Calcule la somme du PnL réalisé pour les trades clôturés.
        """
        closed = await self.get_closed_trades(trading_mode=trading_mode)
        total_pnl = 0.0
        for t in closed:
            if t.pnl is not None:
                total_pnl += float(t.pnl)
        return total_pnl
