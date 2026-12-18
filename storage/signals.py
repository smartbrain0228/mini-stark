from __future__ import annotations

from dataclasses import asdict
from enum import Enum
from typing import Any

from storage.supabase import SUPABASE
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


class SignalRepository:
    """
    Responsable du stockage des signaux.
    """

    def __init__(self) -> None:

        self._table = "signals"

    # ==========================================================
    # Sérialisation → Supabase
    # ==========================================================

    def _to_record(
        self,
        signal: Signal,
    ) -> dict[str, Any]:
        """
        Convertit un Signal vers un enregistrement Supabase sérialisable.
        """

        record = asdict(signal)

        # Enums racine
        if isinstance(signal.status, Enum):
            record["status"] = signal.status.value
        elif isinstance(record.get("status"), Enum):
            record["status"] = record["status"].value

        if isinstance(signal.spot_bias, Enum):
            record["spot_bias"] = signal.spot_bias.value
        elif isinstance(record.get("spot_bias"), Enum):
            record["spot_bias"] = record["spot_bias"].value

        if isinstance(signal.futures_bias, Enum):
            record["futures_bias"] = signal.futures_bias.value
        elif isinstance(record.get("futures_bias"), Enum):
            record["futures_bias"] = record["futures_bias"].value

        # Enums dans les sous-objets JSONB
        for event_key in ("sweep", "mss", "fvg", "bos"):
            event_dict = record.get(event_key)
            if isinstance(event_dict, dict) and "direction" in event_dict:
                val = event_dict["direction"]
                if isinstance(val, Enum):
                    event_dict["direction"] = val.value

        tp_dict = record.get("trade_plan")
        if isinstance(tp_dict, dict) and "side" in tp_dict:
            val = tp_dict["side"]
            if isinstance(val, Enum):
                tp_dict["side"] = val.value

        return record

    # ==========================================================
    # Désérialisation ← Supabase
    # ==========================================================

    def _from_record(
        self,
        record: dict[str, Any],
    ) -> Signal:
        """
        Reconstruit un Signal typé depuis un enregistrement Supabase.
        """

        data = dict(record)

        # Enums racine
        if "status" in data and isinstance(data["status"], str):
            data["status"] = SignalStatus(data["status"])

        if "spot_bias" in data and isinstance(data["spot_bias"], str):
            data["spot_bias"] = Bias(data["spot_bias"])

        if "futures_bias" in data and isinstance(data["futures_bias"], str):
            data["futures_bias"] = Bias(data["futures_bias"])

        # Dataclasses JSONB
        if data.get("premium_discount") and isinstance(
            data["premium_discount"], dict
        ):
            data["premium_discount"] = PremiumDiscountZone(
                **data["premium_discount"]
            )

        for key, cls in (
            ("sweep", SweepEvent),
            ("mss", MssEvent),
            ("fvg", FvgEvent),
            ("bos", BosEvent),
        ):
            if data.get(key) and isinstance(data[key], dict):
                d = dict(data[key])
                if "direction" in d and isinstance(d["direction"], str):
                    d["direction"] = Bias(d["direction"])
                data[key] = cls(**d)

        if data.get("trade_plan") and isinstance(data["trade_plan"], dict):
            tp = dict(data["trade_plan"])
            if "side" in tp and isinstance(tp["side"], str):
                tp["side"] = TradeSide(tp["side"])
            data["trade_plan"] = TradePlan(**tp)

        return Signal(**data)

    # ==========================================================
    # CRUD
    # ==========================================================

    async def create(
        self,
        *,
        signal: Signal,
    ) -> None:
        """
        Enregistre un nouveau signal.
        """

        try:
            (
                SUPABASE.client.table(self._table)
                .insert(self._to_record(signal))
                .execute()
            )
        except Exception as exc:
            raise RuntimeError(
                "Impossible d'enregistrer le signal."
            ) from exc

    async def get(
        self,
        *,
        signal_id: str,
    ) -> Signal | None:
        """
        Retourne un signal.
        """

        try:
            result = (
                SUPABASE.client.table(self._table)
                .select("*")
                .eq("id", signal_id)
                .single()
                .execute()
            )
        except Exception as exc:
            raise RuntimeError(
                "Impossible de récupérer le signal."
            ) from exc

        if not result.data:
            return None

        return self._from_record(result.data)

    async def all(
        self,
    ) -> list[Signal]:
        """
        Retourne tous les signaux.
        """

        try:
            result = (
                SUPABASE.client.table(self._table)
                .select("*")
                .execute()
            )
        except Exception as exc:
            raise RuntimeError(
                "Impossible de récupérer tous les signaux."
            ) from exc

        return [
            self._from_record(row)
            for row in result.data
        ]

    async def get_recent_signals(
        self,
        *,
        limit: int = 10,
    ) -> list[Signal]:
        """
        Retourne les derniers signaux enregistrés, triés par ordre antéchronologique.
        Lecture seule, déterministe, sans effet de bord.
        """
        try:
            result = (
                SUPABASE.client.table(self._table)
                .select("*")
                .order("created_at", desc=True)
                .limit(limit)
                .execute()
            )
        except Exception as exc:
            raise RuntimeError(
                "Impossible de récupérer les signaux récents."
            ) from exc

        return [
            self._from_record(row)
            for row in result.data
        ]

    async def delete(
        self,
        *,
        signal_id: str,
    ) -> None:
        """
        Supprime un signal.
        """

        try:
            (
                SUPABASE.client.table(self._table)
                .delete()
                .eq("id", signal_id)
                .execute()
            )
        except Exception as exc:
            raise RuntimeError(
                "Impossible de supprimer le signal."
            ) from exc