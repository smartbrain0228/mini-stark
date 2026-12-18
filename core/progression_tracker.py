"""
core/progression_tracker.py

Composant d'observation et d'idempotence de la progression d'un setup SMC.
Garantit qu'aucune notification en double n'est émise pour la même étape sur un slot donné.
N'exécute aucun calcul SMC et ne modifie jamais les signaux.
"""

from __future__ import annotations

from typing import Any
from strategy.models import Bias, FvgEvent, MssEvent, Signal, SignalStatus, SweepEvent, TradePlan


class ProgressionTracker:
    """
    Suit la progression des étapes SMC pour chaque slot et filtre les doublons.
    Chaque slot possède son propre dictionnaire de signatures.
    """

    def __init__(self) -> None:
        # Structure : {slot_id: {milestone_name: signature_tuple}}
        self._signatures: dict[str, dict[str, tuple]] = {}

    def _get_slot_signatures(self, slot_id: str) -> dict[str, tuple]:
        if slot_id not in self._signatures:
            self._signatures[slot_id] = {}
        return self._signatures[slot_id]

    def check_htf_bias(
        self,
        *,
        slot_id: str,
        spot_bias: Bias,
        futures_bias: Bias,
        candle_time: int,
    ) -> tuple[bool, Bias | None]:
        """
        Vérifie si un HTF Bias confirmé est nouveau pour ce slot.
        Retourne (is_new, bias).
        """
        if spot_bias != futures_bias or futures_bias in (Bias.NEUTRAL, None):
            return False, None

        sig = ("HTF_BIAS", futures_bias.value, candle_time)
        slot_sigs = self._get_slot_signatures(slot_id)

        if slot_sigs.get("HTF_BIAS") == sig:
            return False, futures_bias

        slot_sigs["HTF_BIAS"] = sig
        return True, futures_bias

    def check_sweep(
        self,
        *,
        slot_id: str,
        sweep: SweepEvent | None,
    ) -> tuple[bool, SweepEvent | None]:
        """
        Vérifie si un Liquidity Sweep est nouveau pour ce slot.
        Retourne (is_new, sweep_event).
        """
        if sweep is None:
            return False, None

        direction_val = sweep.direction.value if hasattr(sweep.direction, "value") else str(sweep.direction)
        sig = ("SWEEP", sweep.candle_time, float(sweep.swept_price), direction_val)
        slot_sigs = self._get_slot_signatures(slot_id)

        if slot_sigs.get("SWEEP") == sig:
            return False, sweep

        slot_sigs["SWEEP"] = sig
        return True, sweep

    def check_mss(
        self,
        *,
        slot_id: str,
        mss: MssEvent | None,
    ) -> tuple[bool, MssEvent | None]:
        """
        Vérifie si un Market Structure Shift est nouveau pour ce slot.
        Retourne (is_new, mss_event).
        """
        if mss is None:
            return False, None

        direction_val = mss.direction.value if hasattr(mss.direction, "value") else str(mss.direction)
        sig = ("MSS", mss.candle_time, float(mss.pivot_price), direction_val)
        slot_sigs = self._get_slot_signatures(slot_id)

        if slot_sigs.get("MSS") == sig:
            return False, mss

        slot_sigs["MSS"] = sig
        return True, mss

    def check_fvg(
        self,
        *,
        slot_id: str,
        fvg: FvgEvent | None,
    ) -> tuple[bool, FvgEvent | None]:
        """
        Vérifie si un Fair Value Gap est nouveau pour ce slot.
        Retourne (is_new, fvg_event).
        """
        if fvg is None:
            return False, None

        direction_val = fvg.direction.value if hasattr(fvg.direction, "value") else str(fvg.direction)
        candle_time = getattr(fvg, "candle_time", 0)
        sig = ("FVG", candle_time, float(fvg.lower_price), float(fvg.upper_price), direction_val)
        slot_sigs = self._get_slot_signatures(slot_id)

        if slot_sigs.get("FVG") == sig:
            return False, fvg

        slot_sigs["FVG"] = sig
        return True, fvg

    def check_ready(
        self,
        *,
        slot_id: str,
        status: SignalStatus,
        trade_plan: TradePlan | None,
    ) -> tuple[bool, TradePlan | None]:
        """
        Vérifie si un signal READY est nouveau pour ce slot.
        Retourne (is_new, trade_plan).
        """
        if status != SignalStatus.READY or trade_plan is None:
            return False, None

        side_val = trade_plan.side.value if hasattr(trade_plan.side, "value") else str(trade_plan.side)
        sig = (
            "READY",
            side_val,
            float(trade_plan.entry_price),
            float(trade_plan.stop_loss),
            float(trade_plan.take_profit),
        )
        slot_sigs = self._get_slot_signatures(slot_id)

        if slot_sigs.get("READY") == sig:
            return False, trade_plan

        slot_sigs["READY"] = sig
        return True, trade_plan

    def reset(self, slot_id: str) -> None:
        """
        Réinitialise les signatures mémorisées pour un slot
        (appelé lors de l'ouverture d'un trade, invalidation, reconfiguration ou arrêt).
        """
        self._signatures.pop(slot_id, None)

    def clear_all(self) -> None:
        """Réinitialise toutes les signatures pour tous les slots."""
        self._signatures.clear()
