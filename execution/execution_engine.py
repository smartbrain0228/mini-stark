from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from decimal import Decimal
import logging
from typing import Any
from uuid import uuid4

from config.capital_profiles import CAPITAL_PROFILES, CapitalProfile
from config.leverage_profiles import LEVERAGE_PROFILES, LeverageProfile
from config.risk_profiles import RISK_PROFILES, RiskProfile, RiskType
from config.trading_mode import TradingEnvironment
from core.models.slot import Slot
from core.models.slot_config import SlotConfig
from execution.exchange_interface import (
    ExchangeClosePositionResult,
    ExchangeExecutionInterface,
    ExchangeExecutionSummary,
    ExchangeOrderSubmissionResult,
)
from execution.position_manager import PositionManager
from execution.risk_manager import RiskManager
from execution.trade_manager import TradeManager
from risk_management.tp_sl_policy import TpSlPolicySnapshot
from storage.trades import TradeRepository
from strategy.models import (
    Signal,
    SignalStatus,
    Trade,
    TradeSide,
    TradeStatus,
)

logger = logging.getLogger(__name__)


def _safe_decimal(val: Any) -> Decimal | None:
    if val is None:
        return None
    if isinstance(val, Decimal):
        return val
    try:
        return Decimal(str(val))
    except Exception:
        return None


def _resolve_capital_profile(capital_max: float) -> CapitalProfile:
    for profile in CAPITAL_PROFILES:
        if not profile.custom and profile.value == capital_max:
            return profile
    return CapitalProfile(
        id=10,
        value=capital_max,
        label=f"Max {capital_max:g} USDT",
        custom=True,
    )


def _resolve_risk_profile(risk_type: RiskType, risk_max: float) -> RiskProfile:
    for profile in RISK_PROFILES:
        if not profile.custom and profile.type == risk_type and profile.value == risk_max:
            return profile
    custom_id = 9 if risk_type == RiskType.FIXED else 16
    unit = "USDT" if risk_type == RiskType.FIXED else "%"
    return RiskProfile(
        id=custom_id,
        type=risk_type,
        value=risk_max,
        label=f"Max {risk_max:g} {unit}",
        custom=True,
    )


def _resolve_leverage_profile(leverage_max: int) -> LeverageProfile:
    for profile in LEVERAGE_PROFILES:
        if not profile.custom and profile.value == leverage_max:
            return profile
    return LeverageProfile(
        id=10,
        value=leverage_max,
        label=f"Max {leverage_max}x",
        custom=True,
    )


class ExecutionEngine:
    """
    Orchestre l'exécution des signaux et la gestion des positions ouvertes sur OKX Demo
    via `ExchangeExecutionInterface` (`OkxDemoExecutionAdapter`).

    Responsabilités :
    - Recevoir un Signal READY avec son Slot et SlotConfig (strictement isolé en DEMO ;
      PAPER utilise son propre PaperExecutionEngine et LIVE est bloqué).
    - Vérifier l'anti-doublon (slot, symbol), les ordres SQLite actifs et les quotas du slot.
    - Valider et calculer la taille de position via RiskManager (règles métier inchangées).
    - Exécuter via `ExchangeExecutionInterface.place_order` (sizing SWAP Decimal, preflight,
      synchronisation du levier, persistance SQLite pré-envoi `CREATED`, soumission unique).
    - Gérer les états `UNKNOWN` / `PENDING` / `PARTIALLY_FILLED` par réconciliation sans retry POST.
    - Piloter Break-Even, Trailing SL, Dynamic TP (`TradeManager`) et clôture (`close_position`).
    """

    def __init__(
        self,
        *,
        position_manager: PositionManager,
        risk_manager: RiskManager,
        trade_manager: TradeManager,
        trade_repository: TradeRepository,
        exchange_adapter: ExchangeExecutionInterface | None = None,
        okx_adapter: ExchangeExecutionInterface | None = None,
        okx_sizing_adapter: Any | None = None,
        okx_td_mode: str = "isolated",
        execution_exchange: str = "OKX",
    ) -> None:
        self._positions = position_manager
        self._risk = risk_manager
        self._trade_manager = trade_manager
        self._trade_repository = trade_repository

        resolved_adapter = exchange_adapter if exchange_adapter is not None else okx_adapter
        self._adapter: ExchangeExecutionInterface | None = resolved_adapter
        self._okx_adapter: ExchangeExecutionInterface | None = resolved_adapter
        self._okx_sizing = okx_sizing_adapter
        self._okx_td_mode = str(okx_td_mode).strip().lower() or "isolated"
        self._execution_exchange = str(execution_exchange).strip().upper() or "OKX"

        self._okx_pending: dict[str, dict[str, Any]] = {}
        self._emergency_closing: set[str] = set()
        self._unprotected_positions: set[str] = set()
        self._execution_lock = asyncio.Lock()
        self._orchestrator: Any | None = None

        if self._trade_manager is not None and hasattr(self._trade_manager, "set_exchange_adapter"):
            self._trade_manager.set_exchange_adapter(resolved_adapter)

    @property
    def exchange_adapter(self) -> ExchangeExecutionInterface | None:
        return self._adapter

    def set_exchange_adapter(self, adapter: ExchangeExecutionInterface | None) -> None:
        """Met à jour l'adaptateur d'exécution commun et le propage à TradeManager."""
        self._adapter = adapter
        self._okx_adapter = adapter
        if self._trade_manager is not None and hasattr(self._trade_manager, "set_exchange_adapter"):
            self._trade_manager.set_exchange_adapter(adapter)

    def set_orchestrator(self, orchestrator: Any) -> None:
        """Injecte l'orchestrateur de slots pour la notification des transitions de cycle de vie."""
        self._orchestrator = orchestrator
        if self._trade_manager is not None and hasattr(self._trade_manager, "set_orchestrator"):
            self._trade_manager.set_orchestrator(orchestrator)

    def _require_demo_adapter(self, slot: Slot) -> ExchangeExecutionInterface:
        if slot.trading_mode == TradingEnvironment.LIVE:
            raise RuntimeError(
                f"SÉCURITÉ ABORT : [{slot.slot_id}] L'exécution LIVE est strictement désactivée."
            )
        if slot.trading_mode == TradingEnvironment.PAPER:
            raise RuntimeError(
                f"VIOLATION ISOLATION : [{slot.slot_id}] Un slot PAPER ne doit jamais utiliser ExecutionEngine."
            )
        if slot.trading_mode != TradingEnvironment.DEMO:
            raise RuntimeError(
                f"[{slot.slot_id}] Environnement non autorisé pour l'exécution OKX : {slot.trading_mode!r}"
            )
        if self._adapter is None:
            raise RuntimeError(
                f"[{slot.slot_id}] Aucun adaptateur ExchangeExecutionInterface (OKX Demo) n'est configuré."
            )
        return self._adapter

    def has_pending_orders_for_slot(self, slot_id: str) -> bool:
        """Indique si une soumission d'ordre OKX non terminale est mémorisée pour ce slot."""
        return any(
            getattr(item.get("slot"), "slot_id", None) == slot_id
            for item in self._okx_pending.values()
        )

    async def execute_signal(
        self,
        *,
        slot: Slot,
        slot_config: SlotConfig,
        signal: Signal,
        account_balance: float,
    ) -> bool:
        """
        Exécute un signal READY pour un slot DEMO donné via `ExchangeExecutionInterface`.
        Retourne True uniquement lorsqu'une position est confirmée ouverte (`FILLED`).
        """
        async with self._execution_lock:
            adapter = self._require_demo_adapter(slot)

            if signal.status != SignalStatus.READY:
                return False

            trade_plan = signal.trade_plan
            if trade_plan is None:
                return False

            symbol = slot_config.asset_symbol

            # ==========================================================
            # 1. Anti-doublon par couple (slot_id, symbol) & ordres en attente
            # ==========================================================
            if self._positions.exists(slot=slot, symbol=symbol):
                return False
            if any(
                item.get("slot").slot_id == slot.slot_id
                and item.get("slot_config").asset_symbol.upper() == symbol.upper()
                for item in self._okx_pending.values()
            ):
                return False

            # ==========================================================
            # 2. Vérification max_positions & max_trades par slot
            # ==========================================================
            if self._positions.count_for_slot(slot) >= slot_config.max_positions:
                return False

            if slot_config.max_trades is not None:
                executed_trades_count = (
                    await self._trade_repository.count_executed_trades_for_slot(slot=slot)
                )
                if executed_trades_count >= slot_config.max_trades:
                    return False

            # ==========================================================
            # 3. Validation et dimensionnement commun (compute_dynamic_sizing)
            # ==========================================================
            if not self._risk.validate(trade_plan=trade_plan):
                return False

            from risk_management.dynamic_sizing import compute_sizing_for_slot

            sizing_res = compute_sizing_for_slot(
                slot_config=slot_config,
                trade_plan=trade_plan,
                available_balance=account_balance,
            )
            if not sizing_res.accepted:
                logger.warning(
                    "[%s][%s] Trade OKX Demo refusé par dynamic_sizing : %s",
                    slot.slot_id,
                    symbol,
                    sizing_res.rejection_reason,
                )
                return False

            quantity = sizing_res.quantity
            applied_leverage = sizing_res.applied_leverage

            # Garde SQLite post-redémarrage : empêche toute double soumission si un ordre est actif/UNKNOWN
            if hasattr(adapter, "has_active_order_for_slot") and await adapter.has_active_order_for_slot(
                slot_id=slot.slot_id,
                inst_id=symbol,
            ):
                logger.warning(
                    "[%s][%s] Ordre OKX déjà actif ou UNKNOWN dans SQLite ; nouvelle soumission bloquée.",
                    slot.slot_id,
                    symbol,
                )
                return False

            client_trade_uid = str(uuid4())
            return await self._execute_okx_signal(
                adapter=adapter,
                slot=slot,
                slot_config=slot_config,
                signal=signal,
                trade_plan=trade_plan,
                quantity=quantity,
                applied_leverage=applied_leverage,
                client_trade_uid=client_trade_uid,
            )

    async def _execute_okx_signal(
        self,
        *,
        adapter: ExchangeExecutionInterface,
        slot: Slot,
        slot_config: SlotConfig,
        signal: Signal,
        trade_plan: Any,
        quantity: float,
        applied_leverage: int,
        client_trade_uid: str,
    ) -> bool:
        """
        Délègue la soumission à `ExchangeExecutionInterface.place_order` :
        sizing SWAP Decimal -> preflight -> synchronisation du levier ->
        persistance SQLite pré-envoi (`CREATED`) -> POST unique avec SL/TP attachés.
        """
        symbol = slot_config.asset_symbol
        try:
            submission: ExchangeOrderSubmissionResult = await adapter.place_order(
                slot_id=slot.slot_id,
                symbol=symbol,
                trade_plan=trade_plan,
                risk_manager_quantity=Decimal(str(quantity)),
                applied_leverage=applied_leverage,
                client_trade_uid=client_trade_uid,
                order_type="market",
                td_mode=self._okx_td_mode,
                attach_sl_tp=True,
            )
        except Exception as exc:
            logger.warning(
                "[%s][%s] Rejet pré-soumission ou dimensionnement OKX Demo : %s",
                slot.slot_id,
                symbol,
                exc,
            )
            if self._orchestrator is not None and hasattr(self._orchestrator, "on_exchange_error"):
                side_str = (
                    trade_plan.side.value
                    if hasattr(trade_plan.side, "value")
                    else str(trade_plan.side)
                )
                try:
                    await self._orchestrator.on_exchange_error(
                        slot=slot,
                        symbol=symbol,
                        side=side_str,
                        action_type="Entry Order",
                        requested=float(trade_plan.entry_price),
                        current=None,
                        error=str(exc),
                    )
                except Exception:
                    pass
            return False

        state = submission.lifecycle_state
        if not submission.succeeded or state in {"REJECTED", "CANCELED", "EXPIRED", "INCONSISTENT"}:
            logger.warning(
                "[%s][%s] Ordre d'entrée OKX non retenu (state=%s, s_code=%s, msg=%s).",
                slot.slot_id,
                symbol,
                state,
                submission.s_code,
                submission.error_message or submission.s_msg,
            )
            return False

        pending_ctx: dict[str, Any] = {
            "submission": submission,
            "cl_ord_id": submission.cl_ord_id,
            "ord_id": submission.ord_id,
            "inst_id": submission.inst_id,
            "slot": slot,
            "slot_config": slot_config,
            "trade_plan": trade_plan,
            "applied_leverage": applied_leverage,
            "client_trade_uid": client_trade_uid,
        }

        if state != "FILLED":
            # États CREATED, PENDING, PARTIALLY_FILLED ou UNKNOWN : conservés pour réconciliation sans re-POST
            self._okx_pending[submission.cl_ord_id] = pending_ctx
            logger.info(
                "[%s][%s] Ordre OKX clOrdId=%s en état '%s' — suivi par réconciliation.",
                slot.slot_id,
                symbol,
                submission.cl_ord_id,
                state,
            )
            return False

        trade = await self._materialize_filled_okx_trade(
            adapter=adapter,
            pending=pending_ctx,
            executed_base_qty=submission.executed_base_quantity,
            avg_fill_price=submission.average_fill_price,
            ord_id=submission.ord_id,
        )
        protected, confirmed_sl, confirmed_tp = await self._ensure_exchange_protection(
            adapter=adapter,
            slot=slot,
            symbol=symbol,
            inst_id=submission.inst_id,
            side=trade.side,
            expected_sl=submission.normalized_stop_loss,
            expected_tp=submission.normalized_take_profit,
            quantity=submission.executed_base_quantity,
            client_trade_uid=client_trade_uid,
        )
        if not protected:
            return False
        if confirmed_sl is not None:
            trade.stop_loss = confirmed_sl
        if confirmed_tp is not None:
            trade.take_profit = confirmed_tp
        self._positions.add(position=trade)
        await self._trade_repository.create(trade=trade)
        if self._orchestrator is not None and hasattr(self._orchestrator, "on_trade_opened"):
            try:
                await self._orchestrator.on_trade_opened(trade)
            except Exception as exc:
                logger.error("[%s] Erreur on_trade_opened : %s", slot.slot_id, exc)
        return True

    async def _materialize_filled_okx_trade(
        self,
        *,
        adapter: ExchangeExecutionInterface,
        pending: dict[str, Any],
        executed_base_qty: Decimal,
        avg_fill_price: Decimal | None,
        ord_id: str | None,
    ) -> Trade:
        slot_config: SlotConfig = pending["slot_config"]
        plan = pending["trade_plan"]
        sub: ExchangeOrderSubmissionResult = pending["submission"]

        capital_profile = _resolve_capital_profile(slot_config.capital_max)
        risk_profile = _resolve_risk_profile(slot_config.risk_type, slot_config.risk_max)
        leverage_profile = _resolve_leverage_profile(slot_config.leverage_max)

        entry_fee: Decimal | None = None
        resolved_px = avg_fill_price or sub.normalized_entry_price
        try:
            summary = await adapter.get_execution_summary(
                symbol=sub.inst_id,
                order_id=ord_id or None,
                cl_ord_id=sub.cl_ord_id,
            )
            if summary.confirmed:
                if summary.avg_price is not None:
                    resolved_px = summary.avg_price
                entry_fee = summary.fees
        except Exception:
            pass

        if hasattr(slot_config, "to_tp_sl_policy_snapshot"):
            policy_snapshot = slot_config.to_tp_sl_policy_snapshot()
        else:
            enable_dyn_sl = bool(getattr(slot_config, "dynamic_stop_loss_enabled", False))
            enable_dyn_tp = bool(getattr(slot_config, "dynamic_take_profit_enabled", False))
            if not enable_dyn_sl and not enable_dyn_tp:
                policy_snapshot = TpSlPolicySnapshot.fixed()
            else:
                policy_snapshot = TpSlPolicySnapshot.dynamic(
                    enable_break_even=enable_dyn_sl,
                    enable_trailing_stop=enable_dyn_sl,
                    enable_dynamic_tp=enable_dyn_tp,
                )

        return Trade(
            slot=pending["slot"],
            symbol=slot_config.asset_symbol,
            strategy=slot_config.strategy,
            timeframe_profile=slot_config.strategy_timeframe_profile,
            side=plan.side,
            status=TradeStatus.OPEN,
            entry_price=resolved_px,
            quantity=executed_base_qty,
            initial_stop_loss=sub.normalized_stop_loss,
            stop_loss=sub.normalized_stop_loss,
            take_profit=sub.normalized_take_profit,
            capital_profile=capital_profile,
            risk_profile=risk_profile,
            leverage_profile=leverage_profile,
            client_trade_uid=pending["client_trade_uid"],
            exchange_order_id=ord_id or sub.ord_id or None,
            entry_fee=entry_fee,
            initial_take_profit=sub.normalized_take_profit,
            tp_sl_policy_json=policy_snapshot.to_json(),
            created_at=datetime.now(timezone.utc),
        )

    async def on_private_ws_order_update(
        self,
        order: Any,
        integration_result: Any | None = None,
    ) -> None:
        """
        Callback temps réel alimenté par `OkxPrivateWebSocketClient`.
        Déclenche immédiatement la promotion ou le nettoyage d'un ordre en attente dès
        qu'un événement WebSocket `orders` le concernant arrive.
        """
        cl_ord_id = str(getattr(order, "cl_ord_id", "") or "").strip()
        if not cl_ord_id or cl_ord_id not in self._okx_pending:
            return
        try:
            await self.reconcile_okx_pending()
        except Exception as exc:
            logger.warning("[OKX] Erreur lors du traitement WS d'un ordre en attente : %s", exc)

    async def reconcile_okx_pending(self) -> dict[str, str]:
        """Réconcilie les soumissions OKX mémorisées via `ExchangeExecutionInterface` (zéro POST)."""
        if self._adapter is None:
            return {}

        results: dict[str, str] = {}
        async with self._execution_lock:
            for cl_ord_id, pending in list(self._okx_pending.items()):
                inst_id = str(pending.get("inst_id") or pending["slot_config"].asset_symbol)
                ord_id = str(pending.get("ord_id") or "") or None
                outcome = await self._adapter.reconcile_order(
                    symbol=inst_id,
                    cl_ord_id=cl_ord_id,
                    ord_id=ord_id,
                )
                state = outcome.lifecycle_state
                results[cl_ord_id] = state

                if state == "FILLED":
                    sub: ExchangeOrderSubmissionResult = pending["submission"]
                    trade = await self._materialize_filled_okx_trade(
                        adapter=self._adapter,
                        pending=pending,
                        executed_base_qty=outcome.executed_base_quantity,
                        avg_fill_price=outcome.average_fill_price,
                        ord_id=outcome.ord_id or ord_id,
                    )
                    protected, confirmed_sl, confirmed_tp = await self._ensure_exchange_protection(
                        adapter=self._adapter,
                        slot=trade.slot,
                        symbol=trade.symbol,
                        inst_id=inst_id,
                        side=trade.side,
                        expected_sl=sub.normalized_stop_loss,
                        expected_tp=sub.normalized_take_profit,
                        quantity=outcome.executed_base_quantity,
                        client_trade_uid=pending["client_trade_uid"],
                    )
                    if protected and not self._positions.exists(slot=trade.slot, symbol=trade.symbol):
                        if confirmed_sl is not None:
                            trade.stop_loss = confirmed_sl
                        if confirmed_tp is not None:
                            trade.take_profit = confirmed_tp
                        self._positions.add(position=trade)
                        await self._trade_repository.create(trade=trade)
                        if self._orchestrator is not None and hasattr(self._orchestrator, "on_trade_opened"):
                            try:
                                await self._orchestrator.on_trade_opened(trade)
                            except Exception as exc:
                                logger.error("[%s] Erreur on_trade_opened : %s", trade.slot.slot_id, exc)
                    self._okx_pending.pop(cl_ord_id, None)
                elif state in {"REJECTED", "CANCELED", "EXPIRED", "INCONSISTENT"}:
                    self._okx_pending.pop(cl_ord_id, None)
        return results

    async def _inspect_exchange_protection(
        self,
        *,
        adapter: ExchangeExecutionInterface,
        inst_id: str,
        side: TradeSide,
    ) -> tuple[Decimal | None, Decimal | None]:
        """Lit les ordres conditionnels réellement actifs sur OKX pour la position."""
        expected_exit_side = "sell" if side == TradeSide.BUY else "buy"
        algos = await adapter.get_pending_conditional_orders(symbol=inst_id)
        confirmed_sl: Decimal | None = None
        confirmed_tp: Decimal | None = None
        target_upper = inst_id.upper()
        for alg in algos:
            if alg.inst_id.upper() != target_upper:
                continue
            if alg.side and alg.side.lower() != expected_exit_side:
                continue
            if alg.sl_trigger_px is not None:
                confirmed_sl = Decimal(str(alg.sl_trigger_px))
            if alg.tp_trigger_px is not None:
                confirmed_tp = Decimal(str(alg.tp_trigger_px))
        return confirmed_sl, confirmed_tp

    async def _notify_protection_incident(
        self,
        *,
        slot: Slot,
        symbol: str,
        side: TradeSide,
        action_type: str,
        requested: Decimal | None,
        error: str,
    ) -> None:
        if self._orchestrator is not None and hasattr(self._orchestrator, "on_exchange_error"):
            side_str = side.value if hasattr(side, "value") else str(side)
            try:
                await self._orchestrator.on_exchange_error(
                    slot=slot,
                    symbol=symbol,
                    side=side_str,
                    action_type=action_type,
                    requested=(float(requested) if requested is not None else None),
                    current=None,
                    error=error,
                )
            except Exception:
                pass

    async def _ensure_exchange_protection(
        self,
        *,
        adapter: ExchangeExecutionInterface,
        slot: Slot,
        symbol: str,
        inst_id: str,
        side: TradeSide,
        expected_sl: Decimal,
        expected_tp: Decimal,
        quantity: Decimal,
        client_trade_uid: str,
    ) -> tuple[bool, Decimal | None, Decimal | None]:
        """
        Garantit qu'une position OKX Demo nouvellement FILLED possède réellement un
        Stop Loss ET un Take Profit actifs côté exchange :
        1. Vérifie les ordres conditionnels sur OKX.
        2. Si SL ou TP manque : UNE seule tentative de réinstallation ciblée.
        3. Revérifie obligatoirement sur OKX après la tentative.
        4. Si toujours incomplet : alerte explicite + fermeture d'urgence (sans double clôture).
        """
        side_str = side.value if hasattr(side, "value") else str(side)
        pos_key = f"{slot.slot_id}:{inst_id.upper()}:{side_str.upper()}"

        confirmed_sl: Decimal | None = None
        confirmed_tp: Decimal | None = None
        try:
            confirmed_sl, confirmed_tp = await self._inspect_exchange_protection(
                adapter=adapter,
                inst_id=inst_id,
                side=side,
            )
        except Exception as exc:
            logger.error(
                "[%s][%s] Impossible de vérifier les protections initiales OKX : %s",
                slot.slot_id,
                inst_id,
                exc,
            )

        if confirmed_sl is not None and confirmed_tp is not None:
            return True, confirmed_sl, confirmed_tp

        missing_sl = expected_sl if confirmed_sl is None else None
        missing_tp = expected_tp if confirmed_tp is None else None
        logger.warning(
            "[%s][%s] Protection initiale OKX incomplète (SL=%s, TP=%s) — tentative unique de secours.",
            slot.slot_id,
            inst_id,
            confirmed_sl is not None,
            confirmed_tp is not None,
        )

        reinstall_succeeded = False
        reinstall_error = ""
        try:
            outcome = await adapter.modify_sl_tp(
                symbol=inst_id,
                stop_loss=missing_sl,
                take_profit=missing_tp,
                side=side,
            )
            reinstall_succeeded = bool(outcome.succeeded)
            if not reinstall_succeeded:
                reinstall_error = f"s_code={outcome.s_code}: {outcome.error_message or outcome.s_msg}"
        except Exception as exc:
            reinstall_error = str(exc)

        if reinstall_succeeded:
            try:
                confirmed_sl, confirmed_tp = await self._inspect_exchange_protection(
                    adapter=adapter,
                    inst_id=inst_id,
                    side=side,
                )
            except Exception as exc:
                reinstall_error = f"Échec revérification post-secours : {exc}"
                confirmed_sl = None
                confirmed_tp = None

        if confirmed_sl is not None and confirmed_tp is not None:
            logger.info(
                "[%s][%s] Protection OKX restaurée et confirmée (SL=%s, TP=%s).",
                slot.slot_id,
                inst_id,
                confirmed_sl,
                confirmed_tp,
            )
            return True, confirmed_sl, confirmed_tp

        # Protection toujours non confirmée -> alerte + fermeture d'urgence (anti-double-clôture)
        reason = (
            reinstall_error
            or f"Protections toujours absentes après secours (SL={confirmed_sl is not None}, TP={confirmed_tp is not None})."
        )
        logger.critical(
            "[%s][%s] POSITION NON PROTÉGÉE : %s — déclenchement fermeture d'urgence.",
            slot.slot_id,
            inst_id,
            reason,
        )
        await self._notify_protection_incident(
            slot=slot,
            symbol=symbol,
            side=side,
            action_type="Unprotected Position — Emergency Close",
            requested=expected_sl,
            error=reason,
        )

        if pos_key in self._emergency_closing:
            return False, None, None
        self._emergency_closing.add(pos_key)
        try:
            close_res = await adapter.close_position(
                slot_id=slot.slot_id,
                symbol=inst_id,
                position_side=side,
                base_quantity=quantity,
                client_trade_uid=client_trade_uid,
                cancel_pending_algos=True,
            )
            if close_res.succeeded:
                logger.critical(
                    "[%s][%s] Fermeture d'urgence OKX confirmée (state=%s).",
                    slot.slot_id,
                    inst_id,
                    close_res.lifecycle_state,
                )
                return False, None, None

            self._unprotected_positions.add(pos_key)
            await self._notify_protection_incident(
                slot=slot,
                symbol=symbol,
                side=side,
                action_type="CRITICAL Emergency Close Failed",
                requested=expected_sl,
                error=f"Échec fermeture d'urgence OKX : s_code={close_res.s_code} {close_res.error_message or close_res.s_msg}",
            )
            return False, None, None
        except Exception as exc:
            self._unprotected_positions.add(pos_key)
            logger.critical(
                "[%s][%s] EXCEPTION CRITIQUE lors de la fermeture d'urgence OKX : %s",
                slot.slot_id,
                inst_id,
                exc,
            )
            await self._notify_protection_incident(
                slot=slot,
                symbol=symbol,
                side=side,
                action_type="CRITICAL Emergency Close Failed",
                requested=expected_sl,
                error=f"Exception fermeture d'urgence OKX : {exc}",
            )
            return False, None, None
        finally:
            self._emergency_closing.discard(pos_key)

    async def manage_positions(
        self,
        *,
        candles_by_symbol: dict[str, list] | None = None,
        slot: Slot | str | None = None,
        candles: list | None = None,
        trade: Trade | None = None,
        timeframe: str | None = None,
    ) -> None:
        """
        Gère les positions DEMO ouvertes sur clôture de bougie :
        - vérifie TP / SL (`TradeManager._check_exit`) ;
        - applique Break-Even, Trailing SL et Dynamic TP via `ExchangeExecutionInterface` ;
        - exécute la clôture `reduceOnly` (avec annulation des algos SL/TP) uniquement si `closed == True`.
        """
        if trade is not None:
            trades_to_manage = [trade]
        elif slot is not None:
            slot_id = slot.slot_id if hasattr(slot, "slot_id") else str(slot)
            trades_to_manage = [
                t
                for t in self._positions.all()
                if getattr(t.slot, "slot_id", None) == slot_id or t.slot == slot
            ]
        else:
            trades_to_manage = list(self._positions.all())

        for t in trades_to_manage:
            if t.slot.trading_mode == TradingEnvironment.PAPER:
                continue

            symbol = t.symbol
            trade_candles = candles
            if trade_candles is None and candles_by_symbol is not None:
                trade_candles = candles_by_symbol.get(symbol)
            if not trade_candles:
                continue

            config = None
            if self._orchestrator is not None and hasattr(self._orchestrator, "get_slot_context"):
                ctx = self._orchestrator.get_slot_context(t.slot.slot_id)
                config = ctx.config if ctx else None

            prev_sl = t.stop_loss
            prev_tp = t.take_profit
            prev_be = t.is_be_reached
            prev_swing = t.last_swing_sl
            was_open = t.status == TradeStatus.OPEN

            closed = await self._trade_manager.manage(
                trade=t,
                candles=trade_candles,
                config=config,
                timeframe=timeframe,
            )

            if not closed:
                if (t.stop_loss, t.take_profit, t.is_be_reached, t.last_swing_sl) != (
                    prev_sl,
                    prev_tp,
                    prev_be,
                    prev_swing,
                ):
                    try:
                        await self._trade_repository.update(trade=t)
                    except Exception as exc:
                        logger.warning(
                            "[%s] Échec mise à jour Supabase (non bloquant) : %s",
                            t.slot.slot_id,
                            exc,
                        )
                continue

            if not was_open:
                self._positions.remove(t)
                continue

            adapter = self._require_demo_adapter(t.slot)
            close_res = await adapter.close_position(
                slot_id=t.slot.slot_id,
                symbol=symbol,
                position_side=t.side,
                base_quantity=Decimal(str(t.quantity)),
                client_trade_uid=t.client_trade_uid,
                td_mode=self._okx_td_mode,
                cancel_pending_algos=True,
            )

            if not close_res.succeeded:
                # Clôture ambiguë (UNKNOWN) ou rejetée : ne pas supprimer fictivement la position en mémoire
                t.status = TradeStatus.OPEN
                t.closed_at = None
                logger.error(
                    "[%s][%s] Échec ou état ambigu de clôture OKX (state=%s, s_code=%s) : %s",
                    t.slot.slot_id,
                    symbol,
                    close_res.lifecycle_state,
                    close_res.s_code,
                    close_res.error_message or close_res.s_msg,
                )
                if self._orchestrator is not None and hasattr(self._orchestrator, "on_exchange_error"):
                    side_str = t.side.value if hasattr(t.side, "value") else str(t.side)
                    try:
                        await self._orchestrator.on_exchange_error(
                            slot=t.slot,
                            symbol=symbol,
                            side=side_str,
                            action_type="Position Close",
                            requested=float(t.exit_price) if t.exit_price is not None else None,
                            current=None,
                            error=close_res.error_message or close_res.s_msg,
                        )
                    except Exception:
                        pass
                continue

            await self._finalize_trade_financials(
                adapter=adapter,
                trade=t,
                close_res=close_res,
                exit_reason=t.exit_reason or "EXIT_TRIGGERED",
                fallback_exit_price=t.exit_price,
            )

            try:
                await self._trade_repository.update(trade=t)
            except Exception as exc:
                logger.warning(
                    "[%s] Échec persistance clôture Supabase (non bloquant) : %s",
                    t.slot.slot_id,
                    exc,
                )

            self._positions.remove(t)
            if self._orchestrator is not None and hasattr(self._orchestrator, "notify_position_closed"):
                self._orchestrator.notify_position_closed(t.slot.slot_id)

            if self._orchestrator is not None and hasattr(self._orchestrator, "on_trade_closed"):
                try:
                    exit_p = (
                        float(t.exit_price)
                        if t.exit_price is not None
                        else float(trade_candles[-1].close)
                    )
                    await self._orchestrator.on_trade_closed(
                        trade=t,
                        exit_price=exit_p,
                        reason=t.exit_reason or "EXIT_TRIGGERED",
                    )
                except Exception as exc:
                    logger.error("[%s] Erreur on_trade_closed : %s", t.slot.slot_id, exc)

    async def close_manual_position(
        self,
        *,
        slot: Slot,
        symbol: str,
    ) -> bool:
        """
        Ferme manuellement et de façon étanche une position DEMO ouverte pour `(slot, symbol)`
        via `ExchangeExecutionInterface.close_position` (annulation des algos SL/TP + ordre `reduceOnly`).
        """
        async with self._execution_lock:
            adapter = self._require_demo_adapter(slot)
            trade = self._positions.get(slot=slot, symbol=symbol)
            if trade is None:
                return False

            close_res = await adapter.close_position(
                slot_id=slot.slot_id,
                symbol=symbol,
                position_side=trade.side,
                base_quantity=Decimal(str(trade.quantity)),
                client_trade_uid=trade.client_trade_uid,
                td_mode=self._okx_td_mode,
                cancel_pending_algos=True,
            )
            if not close_res.succeeded:
                logger.error(
                    "[%s][%s] Clôture manuelle OKX non confirmée (state=%s, s_code=%s) : %s",
                    slot.slot_id,
                    symbol,
                    close_res.lifecycle_state,
                    close_res.s_code,
                    close_res.error_message or close_res.s_msg,
                )
                return False

            trade.status = TradeStatus.CLOSED
            trade.exit_reason = "MANUAL"
            trade.closed_at = datetime.now(timezone.utc)

            await self._finalize_trade_financials(
                adapter=adapter,
                trade=trade,
                close_res=close_res,
                exit_reason="MANUAL",
                fallback_exit_price=close_res.average_exit_price or trade.exit_price,
            )

            if trade.id is not None:
                try:
                    await self._trade_repository.update(trade=trade)
                except Exception as exc:
                    logger.warning(
                        "[%s] Échec persistance clôture manuelle Supabase : %s",
                        slot.slot_id,
                        exc,
                    )

            self._positions.remove(trade)
            if self._orchestrator is not None and hasattr(self._orchestrator, "notify_position_closed"):
                self._orchestrator.notify_position_closed(slot.slot_id)

            if self._orchestrator is not None and hasattr(self._orchestrator, "on_trade_closed"):
                try:
                    exit_p = (
                        float(trade.exit_price)
                        if trade.exit_price is not None
                        else float(trade.entry_price)
                    )
                    await self._orchestrator.on_trade_closed(
                        trade=trade,
                        exit_price=exit_p,
                        reason="MANUAL_CLOSE",
                    )
                except Exception as exc:
                    logger.error("[%s] Erreur on_trade_closed : %s", slot.slot_id, exc)

            return True

    async def _finalize_trade_financials(
        self,
        *,
        adapter: ExchangeExecutionInterface,
        trade: Trade,
        close_res: ExchangeClosePositionResult | None,
        exit_reason: str,
        fallback_exit_price: Any | None = None,
    ) -> None:
        """
        Enrichit de façon idempotente et non bloquante les données financières d'un trade clôturé
        à partir des résultats typés `ExchangeClosePositionResult` et `ExchangeExecutionSummary`.
        """
        if trade.pnl_source == "EXCHANGE_CONFIRMED" and trade.closed_at is not None:
            return

        trade.exit_reason = trade.exit_reason or exit_reason
        if trade.closed_at is None:
            trade.closed_at = datetime.now(timezone.utc)

        close_ord_id: str | None = trade.exchange_close_order_id
        close_cl_id: str | None = None
        if close_res is not None:
            if close_res.ord_id:
                close_ord_id = close_res.ord_id
                trade.exchange_close_order_id = close_ord_id
            if close_res.cl_ord_id:
                close_cl_id = close_res.cl_ord_id

        close_summary: ExchangeExecutionSummary | None = None
        if close_ord_id or close_cl_id:
            try:
                close_summary = await adapter.get_execution_summary(
                    symbol=trade.symbol,
                    order_id=close_ord_id,
                    cl_ord_id=close_cl_id,
                )
            except Exception as exc:
                logger.warning(
                    "[%s] Récupération détails exécution clôture OKX échouée : %s",
                    trade.slot.slot_id,
                    exc,
                )

        if trade.entry_fee is None and trade.exchange_order_id:
            try:
                open_summary = await adapter.get_execution_summary(
                    symbol=trade.symbol,
                    order_id=trade.exchange_order_id,
                )
                if open_summary.confirmed:
                    if open_summary.fees is not None:
                        trade.entry_fee = open_summary.fees
                    if open_summary.avg_price is not None:
                        trade.entry_price = open_summary.avg_price
            except Exception as exc:
                logger.warning(
                    "[%s] Récupération détails exécution ouverture OKX échouée : %s",
                    trade.slot.slot_id,
                    exc,
                )

        confirmed_exit_px: Decimal | None = None
        if close_summary is not None and close_summary.confirmed and close_summary.avg_price is not None:
            confirmed_exit_px = close_summary.avg_price
        elif close_res is not None and close_res.average_exit_price is not None:
            confirmed_exit_px = close_res.average_exit_price

        if confirmed_exit_px is not None:
            trade.exit_price = confirmed_exit_px
        elif trade.exit_price is None:
            fb_px = _safe_decimal(fallback_exit_price)
            if fb_px is not None:
                trade.exit_price = fb_px

        if close_summary is not None and isinstance(close_summary.exec_time, datetime):
            trade.closed_at = close_summary.exec_time

        gross_pnl: Decimal | None = None
        if trade.exit_price is not None:
            entry_d = Decimal(str(trade.entry_price))
            exit_d = Decimal(str(trade.exit_price))
            qty_d = Decimal(str(trade.quantity))
            side_str = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
            if side_str.upper() in ("BUY", "LONG"):
                gross_pnl = (exit_d - entry_d) * qty_d
            else:
                gross_pnl = (entry_d - exit_d) * qty_d
        trade.gross_pnl = gross_pnl

        exit_fee_val: Decimal | None = None
        if close_summary is not None and close_summary.fees is not None:
            exit_fee_val = close_summary.fees
        elif close_res is not None and close_res.fees is not None:
            exit_fee_val = close_res.fees
        if exit_fee_val is not None and trade.exit_fee is None:
            trade.exit_fee = exit_fee_val

        fees_complete = trade.entry_fee is not None and trade.exit_fee is not None
        if fees_complete:
            trade.fees = trade.entry_fee + trade.exit_fee
        else:
            trade.fees = None

        confirmed_net_pnl: Decimal | None = None
        if close_summary is not None and close_summary.closed_pnl is not None:
            confirmed_net_pnl = close_summary.closed_pnl
        elif close_res is not None and close_res.realized_pnl is not None:
            confirmed_net_pnl = close_res.realized_pnl

        # `closed_pnl` retourné par `ExchangeExecutionSummary` (OKX `agg.net_pnl`) inclut déjà
        # la commission de l'ordre de clôture ; on retranche uniquement `entry_fee` si connue,
        # sans jamais déduire `exit_fee` une seconde fois.
        if confirmed_net_pnl is not None:
            net_total = (
                confirmed_net_pnl - trade.entry_fee
                if trade.entry_fee is not None
                else confirmed_net_pnl
            )
            trade.net_pnl = net_total
            trade.pnl = net_total
            trade.pnl_source = "EXCHANGE_CONFIRMED"
        elif gross_pnl is not None and fees_complete and confirmed_exit_px is not None:
            trade.net_pnl = gross_pnl - trade.fees
            trade.pnl = trade.net_pnl
            trade.pnl_source = "EXCHANGE_CONFIRMED"
        else:
            if gross_pnl is not None and trade.pnl is None:
                trade.pnl = gross_pnl
            trade.pnl_source = "ESTIMATED" if trade.exit_price is not None else "INCOMPLETE"
