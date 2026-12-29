from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from config.trading_mode import TradingEnvironment
from execution.exchange_interface import (
    ExchangeConditionalMutationOutcome,
    ExchangeExecutionInterface,
)
from risk_management.tp_sl_policy import (
    TpSlDecision,
    TpSlPolicyEvaluator,
    TpSlPolicySnapshot,
)
from strategy.models import Trade, TradeStatus


def _to_dec(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


class TradeManager:
    """
    Gère une position OKX DEMO déjà ouverte en déléguant les calculs TP/SL au
    moteur pur `TpSlPolicyEvaluator` et l'exécution à `ExchangeExecutionInterface`.

    Garanties :
    - Mode FIXED : aucun Break-Even, aucun Trailing Stop, aucun Dynamic TP, aucun appel OKX.
    - Mode DYNAMIC : Break-Even (+1R), Trailing Stop SMC (après BE) et Dynamic TP (opt-in).
    - Transactionnel : aucune mutation mémoire de `trade` avant confirmation `outcome.succeeded`.
    - En cas de refus OKX ou d'exception : conservation des anciennes valeurs et notification d'erreur.
    """

    def __init__(
        self,
        *,
        exchange_adapter: ExchangeExecutionInterface | None = None,
    ) -> None:
        self._adapter: ExchangeExecutionInterface | None = exchange_adapter
        self._orchestrator: Any | None = None
        # Clés (slot_id:SYMBOL:SIDE) exigeant une réconciliation OKX avant reprise dynamique.
        self._needs_reconciliation: set[str] = set()

    @property
    def exchange_adapter(self) -> ExchangeExecutionInterface | None:
        return self._adapter

    def set_exchange_adapter(self, adapter: ExchangeExecutionInterface | None) -> None:
        self._adapter = adapter

    def set_orchestrator(self, orchestrator: Any) -> None:
        self._orchestrator = orchestrator

    def _require_adapter(self, slot: Any) -> ExchangeExecutionInterface:
        mode = getattr(slot, "trading_mode", None)
        slot_id = getattr(slot, "slot_id", str(slot))
        if mode == TradingEnvironment.LIVE:
            raise RuntimeError(f"SÉCURITÉ ABORT : [{slot_id}] TradeManager interdit en mode LIVE.")
        if mode == TradingEnvironment.PAPER:
            raise RuntimeError(f"VIOLATION ISOLATION : [{slot_id}] TradeManager interdit en mode PAPER.")
        if mode != TradingEnvironment.DEMO:
            raise RuntimeError(f"[{slot_id}] Mode non supporté par TradeManager : {mode!r}")
        if self._adapter is None:
            raise RuntimeError(
                f"[{slot_id}] Aucun ExchangeExecutionInterface configuré dans TradeManager."
            )
        return self._adapter

    def _resolve_slot_config(self, trade: Trade, config: Any | None) -> Any | None:
        if config is not None:
            return config
        if (
            self._orchestrator is not None
            and hasattr(self._orchestrator, "get_slot_context")
        ):
            ctx = self._orchestrator.get_slot_context(trade.slot.slot_id)
            return ctx.config if ctx else None
        return None

    def _build_policy_snapshot(self, trade: Trade, config: Any | None) -> TpSlPolicySnapshot:
        """
        Résout la politique TP/SL de la position :
        1. Si `trade.tp_sl_policy_json` est présent, utilise STRICTEMENT ce snapshot figé
           (indépendant de toute modification Telegram ultérieure).
        2. Si le trade est déjà persisté (`trade.id is not None`) mais sans snapshot,
           applique le fallback conservateur `FIXED` (Règle 6).
        3. Uniquement pour un trade non persisté sans snapshot, construit depuis `config`
           (avec fallback `FIXED` si `config is None`).
        """
        raw_snapshot = getattr(trade, "tp_sl_policy_json", None)
        if raw_snapshot is not None:
            return TpSlPolicySnapshot.from_json(raw_snapshot)

        if getattr(trade, "id", None) is not None:
            return TpSlPolicySnapshot.fixed()

        slot_config = self._resolve_slot_config(trade, config)
        if slot_config is None:
            return TpSlPolicySnapshot.fixed()

        enable_dyn_sl = bool(getattr(slot_config, "dynamic_stop_loss_enabled", False))
        enable_dyn_tp = bool(getattr(slot_config, "dynamic_take_profit_enabled", False))

        if not enable_dyn_sl and not enable_dyn_tp:
            return TpSlPolicySnapshot.fixed()

        return TpSlPolicySnapshot.dynamic(
            enable_break_even=enable_dyn_sl,
            enable_trailing_stop=enable_dyn_sl,
            enable_dynamic_tp=enable_dyn_tp,
            stop_loss_monitor_timeframe=getattr(slot_config, "stop_loss_monitor_timeframe", None),
            take_profit_monitor_timeframe=getattr(slot_config, "take_profit_monitor_timeframe", None),
        )

    @staticmethod
    def _position_key(trade: Trade) -> str:
        side_str = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
        return f"{trade.slot.slot_id}:{trade.symbol.upper()}:{side_str.upper()}"

    def needs_reconciliation(self, trade: Trade) -> bool:
        return self._position_key(trade) in self._needs_reconciliation

    async def _reconcile_exchange_protection(self, *, trade: Trade) -> bool:
        """
        Interroge OKX Demo pour vérifier l'état réel des protections SL/TP avant de
        reprendre toute gestion dynamique après un timeout ou une exception réseau.
        """
        key = self._position_key(trade)
        adapter = self._require_adapter(trade.slot)
        side_str = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
        expected_exit_side = "sell" if side_str.upper() in ("BUY", "LONG") else "buy"
        try:
            algos = await adapter.get_pending_conditional_orders(symbol=trade.symbol)
        except Exception as exc:
            await self._notify_exchange_failure(
                trade=trade,
                action_type="Protection Reconciliation Failed",
                requested=_to_dec(trade.stop_loss),
                current=_to_dec(trade.stop_loss),
                error=f"Impossible de réconcilier les ordres conditionnels OKX : {exc}",
            )
            return False

        confirmed_sl: Decimal | None = None
        confirmed_tp: Decimal | None = None
        clean_sym = trade.symbol.upper()
        for alg in algos:
            inst_match = (
                alg.inst_id.upper() == clean_sym
                or alg.inst_id.replace("-", "").upper().startswith(clean_sym)
            )
            if not inst_match:
                continue
            if alg.side and alg.side.lower() != expected_exit_side:
                continue
            if alg.sl_trigger_px is not None:
                confirmed_sl = _to_dec(alg.sl_trigger_px)
            if alg.tp_trigger_px is not None:
                confirmed_tp = _to_dec(alg.tp_trigger_px)

        if confirmed_sl is None or confirmed_tp is None:
            await self._notify_exchange_failure(
                trade=trade,
                action_type="Protection Reconciliation Incomplete",
                requested=_to_dec(trade.stop_loss),
                current=_to_dec(trade.stop_loss),
                error=f"Protections OKX incomplètes (SL={confirmed_sl is not None}, TP={confirmed_tp is not None}). Gestion dynamique bloquée.",
            )
            return False

        trade.stop_loss = confirmed_sl
        trade.take_profit = confirmed_tp
        self._needs_reconciliation.discard(key)
        return True

    async def manage(
        self,
        *,
        trade: Trade,
        candles: list,
        config: Any | None = None,
        timeframe: str | None = None,
    ) -> bool:
        """
        Évalue la position ouverte via `TpSlPolicyEvaluator` et applique de manière
        transactionnelle les décisions retournées sur l'adaptateur OKX Demo.

        Retourne True si la position est fermée, False si elle reste ouverte.
        """
        if trade.status == TradeStatus.CLOSED:
            return True

        policy = self._build_policy_snapshot(trade=trade, config=config)

        # Réconciliation obligatoire avant toute reprise dynamique après incident réseau.
        if self.needs_reconciliation(trade):
            reconciled = await self._reconcile_exchange_protection(trade=trade)
            if not reconciled:
                return False

        current_sl = _to_dec(trade.stop_loss)
        current_tp = _to_dec(trade.take_profit)
        current_price = _to_dec(candles[-1].close) if candles else _to_dec(trade.entry_price)
        last_swing_sl = _to_dec(trade.last_swing_sl) if trade.last_swing_sl is not None else None

        initial_sl = (
            _to_dec(trade.initial_stop_loss)
            if getattr(trade, "initial_stop_loss", None) is not None
            else current_sl
        )

        decision = TpSlPolicyEvaluator.evaluate(
            policy=policy,
            side=trade.side,
            entry_price=_to_dec(trade.entry_price),
            current_stop_loss=current_sl,
            current_take_profit=current_tp,
            candles=candles,
            initial_stop_loss=initial_sl,
            is_be_reached=bool(trade.is_be_reached),
            last_swing_sl=last_swing_sl,
            timeframe_profile=trade.timeframe_profile,
            timeframe=timeframe,
        )

        if decision.should_close and decision.exit_reason is not None:
            trade.exit_price = decision.exit_price
            trade.status = TradeStatus.CLOSED
            trade.exit_reason = decision.exit_reason.value
            trade.closed_at = datetime.now(timezone.utc)
            return True

        if decision.new_stop_loss is not None:
            await self._apply_stop_loss_update(
                trade=trade,
                old_sl=current_sl,
                decision=decision,
                current_price=current_price,
            )

        if decision.new_take_profit is not None:
            await self._apply_take_profit_update(
                trade=trade,
                old_tp=current_tp,
                requested_tp=decision.new_take_profit,
            )

        return False

    async def _apply_stop_loss_update(
        self,
        *,
        trade: Trade,
        old_sl: Decimal,
        decision: TpSlDecision,
        current_price: Decimal,
    ) -> bool:
        """
        Applique une mise à jour de Stop Loss (Break-Even et/ou Trailing) via OKX Demo.
        Ne mute `trade` qu'après confirmation `outcome.succeeded`.
        """
        target_sl = decision.new_stop_loss
        if target_sl is None:
            return False

        if decision.break_even_triggered and decision.trailing_triggered:
            action_type = "Break-Even + Trailing SL"
        elif decision.trailing_triggered:
            action_type = "Trailing SL"
        else:
            action_type = "Break-Even"

        adapter = self._require_adapter(trade.slot)
        try:
            outcome: ExchangeConditionalMutationOutcome = await adapter.modify_stop_loss(
                symbol=trade.symbol,
                stop_loss=target_sl,
                side=trade.side,
            )
            if not outcome.succeeded:
                await self._notify_exchange_failure(
                    trade=trade,
                    action_type=action_type,
                    requested=target_sl,
                    current=old_sl,
                    error=f"s_code={outcome.s_code}: {outcome.error_message or outcome.s_msg}",
                )
                return False
        except Exception as exc:
            self._needs_reconciliation.add(self._position_key(trade))
            await self._notify_exchange_failure(
                trade=trade,
                action_type=action_type,
                requested=target_sl,
                current=old_sl,
                error=str(exc),
            )
            raise

        applied_sl = (
            outcome.normalized_stop_loss
            if outcome.normalized_stop_loss is not None
            else target_sl
        )
        trade.stop_loss = applied_sl
        if decision.is_be_reached:
            trade.is_be_reached = True
        if decision.trailing_triggered:
            trade.last_swing_sl = applied_sl

        if (
            decision.break_even_triggered
            and self._orchestrator is not None
            and hasattr(self._orchestrator, "on_break_even_confirmed")
        ):
            try:
                await self._orchestrator.on_break_even_confirmed(
                    trade=trade,
                    old_sl=float(old_sl),
                    new_sl=float(applied_sl),
                    current_price=float(current_price),
                )
            except Exception:
                pass

        if (
            decision.trailing_triggered
            and self._orchestrator is not None
            and hasattr(self._orchestrator, "on_trailing_stop_confirmed")
        ):
            try:
                await self._orchestrator.on_trailing_stop_confirmed(
                    trade=trade,
                    old_sl=float(old_sl),
                    new_sl=float(applied_sl),
                )
            except Exception:
                pass

        return True

    async def _apply_take_profit_update(
        self,
        *,
        trade: Trade,
        old_tp: Decimal,
        requested_tp: Decimal,
    ) -> bool:
        """
        Applique une extension de Take Profit via OKX Demo.
        Ne mute `trade.take_profit` qu'après confirmation `outcome.succeeded`.
        """
        adapter = self._require_adapter(trade.slot)
        try:
            outcome: ExchangeConditionalMutationOutcome = await adapter.modify_take_profit(
                symbol=trade.symbol,
                take_profit=requested_tp,
                side=trade.side,
            )
            if not outcome.succeeded:
                await self._notify_exchange_failure(
                    trade=trade,
                    action_type="Dynamic TP",
                    requested=requested_tp,
                    current=old_tp,
                    error=f"s_code={outcome.s_code}: {outcome.error_message or outcome.s_msg}",
                )
                return False
        except Exception as exc:
            self._needs_reconciliation.add(self._position_key(trade))
            await self._notify_exchange_failure(
                trade=trade,
                action_type="Dynamic TP",
                requested=requested_tp,
                current=old_tp,
                error=str(exc),
            )
            raise

        applied_tp = (
            outcome.normalized_take_profit
            if outcome.normalized_take_profit is not None
            else requested_tp
        )
        trade.take_profit = applied_tp

        if (
            self._orchestrator is not None
            and hasattr(self._orchestrator, "on_dynamic_tp_confirmed")
        ):
            try:
                await self._orchestrator.on_dynamic_tp_confirmed(
                    trade=trade,
                    old_tp=float(old_tp),
                    new_tp=float(applied_tp),
                )
            except Exception:
                pass

        return True

    async def _notify_exchange_failure(
        self,
        *,
        trade: Trade,
        action_type: str,
        requested: Decimal,
        current: Decimal,
        error: str,
    ) -> None:
        if self._orchestrator is not None and hasattr(self._orchestrator, "on_exchange_error"):
            side_str = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
            try:
                await self._orchestrator.on_exchange_error(
                    slot=trade.slot,
                    symbol=trade.symbol,
                    side=side_str,
                    action_type=action_type,
                    requested=float(requested),
                    current=float(current),
                    error=error,
                )
            except Exception:
                pass
