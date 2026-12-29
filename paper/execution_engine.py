"""Moteur Paper déterministe ; aucune dépendance à l'exécution Bybit réelle."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Sequence
from datetime import datetime
from decimal import Decimal

from market.candles import Candle
from risk_management.tp_sl_policy import (
    TpSlExitReason,
    TpSlPolicyEvaluator,
    TpSlPolicySnapshot,
)
from strategy.models import TradePlan, TradeSide

from .fees import PAPER_ENTRY_FEE_RATE, PAPER_EXIT_FEE_RATE, fee
from .models import (
    ExitReason,
    VirtualBalance,
    VirtualOrder,
    VirtualOrderStatus,
    VirtualPosition,
    VirtualPositionStatus,
    decimal,
    utcnow,
)
from .repository import InMemoryPaperRepository
from .sqlite_repository import SqlitePaperRepository


class PaperExecutionEngine:
    """Simule les ordres LIMIT et les sorties sur des candles publiques closes."""

    def __init__(
        self,
        *,
        repository: InMemoryPaperRepository | SqlitePaperRepository,
        entry_fee_rate: Decimal = PAPER_ENTRY_FEE_RATE,
        exit_fee_rate: Decimal = PAPER_EXIT_FEE_RATE,
    ) -> None:
        self._repository = repository
        self._entry_fee_rate = decimal(entry_fee_rate)
        self._exit_fee_rate = decimal(exit_fee_rate)
        self._lock = asyncio.Lock()

    @staticmethod
    def build_idempotency_key(*, slot_id: str, symbol: str, strategy: str, plan: TradePlan, source_candle_time: int) -> str:
        values = (slot_id, symbol.upper(), strategy, plan.side.value, plan.entry_price, plan.stop_loss, plan.take_profit, source_candle_time)
        return hashlib.sha256("|".join(map(str, values)).encode("utf-8")).hexdigest()

    async def submit_signal(
        self,
        *,
        slot_id: str,
        symbol: str,
        strategy: str,
        trade_plan: TradePlan,
        quantity: Decimal | float | str,
        leverage: int,
        source_candle_time: int,
        signal_id: str | None = None,
        expires_at: datetime | None = None,
        exchange: str = "PAPER",
        market_type: str = "FUTURES",
        risk_reward: Decimal | float | str | None = None,
        tp_sl_policy: TpSlPolicySnapshot | None = None,
    ) -> VirtualOrder:
        """Crée un seul ordre pending pour un même setup, sans le connecter au worker."""
        if leverage <= 0:
            raise ValueError("leverage must be positive")
        qty = decimal(quantity)
        if qty <= 0:
            raise ValueError("quantity must be positive")
        if tp_sl_policy is not None and not isinstance(tp_sl_policy, TpSlPolicySnapshot):
            raise ValueError("tp_sl_policy must be a TpSlPolicySnapshot instance")
        policy_json = tp_sl_policy.to_json() if tp_sl_policy is not None else None
        entry = decimal(trade_plan.entry_price)
        margin = entry * qty / Decimal(leverage)
        rr_val = (
            decimal(risk_reward)
            if risk_reward is not None
            else (decimal(trade_plan.reward_risk_ratio) if getattr(trade_plan, "reward_risk_ratio", None) is not None else None)
        )
        key = self.build_idempotency_key(slot_id=slot_id, symbol=symbol, strategy=strategy, plan=trade_plan, source_candle_time=source_candle_time)
        order = VirtualOrder(
            idempotency_key=key, slot_id=slot_id, symbol=symbol.upper(), side=trade_plan.side,
            requested_price=entry, quantity=qty, leverage=leverage, reserved_margin=margin,
            source_candle_time=source_candle_time, stop_loss=decimal(trade_plan.stop_loss),
            take_profit=decimal(trade_plan.take_profit), strategy=strategy,
            exchange=str(exchange).upper(), market_type=str(market_type).upper(), risk_reward=rr_val,
            signal_id=signal_id, expires_at=expires_at, tp_sl_policy_json=policy_json,
        )
        async with self._lock:
            if hasattr(self._repository, "create_order_if_absent_async"):
                saved, _ = await self._repository.create_order_if_absent_async(order)
            else:
                saved, _ = self._repository.create_order_if_absent(order)
            return saved

    async def process_candle(
        self,
        candle: Candle,
        *,
        symbol: str,
        slot_ids: set[str] | None = None,
        history_candles: Sequence[Candle] | None = None,
        timeframe: str | None = None,
    ) -> list[str]:
        """Traite une candle fermée : fill d'abord, puis évaluation TP/SL partagée sur positions antérieures."""
        closed_slot_ids: list[str] = []
        async with self._lock:
            candle_time = candle.time
            touched_orders: list[VirtualOrder] = []
            touched_positions: list[VirtualPosition] = []
            eval_candles = list(history_candles) if history_candles else [candle]
            if not eval_candles or eval_candles[-1].time != candle_time:
                eval_candles.append(candle)

            for order in self._repository.pending_orders(symbol.upper()):
                if slot_ids is not None and order.slot_id not in slot_ids:
                    continue
                if order.last_processed_candle_time is not None and candle_time <= order.last_processed_candle_time:
                    continue
                order.last_processed_candle_time = candle_time
                if order.expires_at is not None and utcnow() >= order.expires_at:
                    order.status = VirtualOrderStatus.EXPIRED
                    touched_orders.append(order)
                    continue
                if self._hits_entry(order, candle):
                    filled_pos = await self.fill_pending_order(order=order, candle=candle, _locked=True)
                    if filled_pos is None:
                        touched_orders.append(order)
                else:
                    touched_orders.append(order)

            for position in self._repository.open_positions(symbol.upper()):
                if slot_ids is not None and position.slot_id not in slot_ids:
                    continue
                if candle_time <= position.opening_candle_time:
                    continue
                if position.last_processed_candle_time is not None and candle_time <= position.last_processed_candle_time:
                    continue
                position.last_processed_candle_time = candle_time

                policy = TpSlPolicySnapshot.from_json(position.tp_sl_policy_json)
                decision = TpSlPolicyEvaluator.evaluate(
                    policy=policy,
                    side=position.side,
                    entry_price=position.entry_price,
                    current_stop_loss=position.stop_loss,
                    current_take_profit=position.take_profit,
                    candles=eval_candles,
                    initial_stop_loss=position.initial_stop_loss,
                    is_be_reached=bool(position.is_be_reached),
                    last_swing_sl=position.last_swing_sl,
                    timeframe=timeframe,
                )

                if decision.should_close and decision.exit_reason is not None and decision.exit_price is not None:
                    exit_reason = (
                        ExitReason.STOP_LOSS
                        if decision.exit_reason == TpSlExitReason.STOP_LOSS
                        else ExitReason.TAKE_PROFIT
                    )
                    closed = await self.close_position(
                        position=position,
                        exit_price=decision.exit_price,
                        reason=exit_reason,
                        _locked=True,
                    )
                    if closed:
                        closed_slot_ids.append(position.slot_id)
                else:
                    if decision.new_stop_loss is not None:
                        position.stop_loss = decision.new_stop_loss
                    if decision.new_take_profit is not None:
                        position.take_profit = decision.new_take_profit
                    if decision.is_be_reached:
                        position.is_be_reached = True
                    if decision.trailing_triggered and decision.last_swing_sl is not None:
                        position.last_swing_sl = decision.last_swing_sl
                    touched_positions.append(position)

            if (touched_orders or touched_positions) and hasattr(self._repository, "commit_candle_updates_async"):
                await self._repository.commit_candle_updates_async(
                    orders=touched_orders,
                    positions=touched_positions,
                )

            self._refresh_unrealized(mark_prices={symbol.upper(): decimal(candle.close)})
        return closed_slot_ids

    async def fill_pending_order(self, *, order: VirtualOrder, candle: Candle, _locked: bool = False) -> VirtualPosition | None:
        if not _locked:
            async with self._lock:
                return await self.fill_pending_order(order=order, candle=candle, _locked=True)
        if order.status is not VirtualOrderStatus.PENDING:
            return None
        entry_fee = fee(price=order.requested_price, quantity=order.quantity, rate=self._entry_fee_rate)
        balance = self._repository.balance(order.slot_id)
        if balance.available_balance is None or balance.available_balance < order.reserved_margin + entry_fee:
            return None

        prev_order_status = order.status
        prev_filled_price = order.filled_price
        prev_filled_at = order.filled_at
        prev_reserved = balance.reserved_margin
        prev_fees = balance.fees
        prev_version = balance.version
        prev_updated_at = balance.updated_at

        order.status = VirtualOrderStatus.FILLED
        order.filled_price = order.requested_price
        order.filled_at = utcnow()
        balance.reserved_margin += order.reserved_margin
        balance.fees += entry_fee
        balance.recalculate()
        position = VirtualPosition(
            trade_id=order.id, order_id=order.id, slot_id=order.slot_id, symbol=order.symbol,
            side=order.side, entry_price=order.requested_price, quantity=order.quantity,
            leverage=order.leverage, margin=order.reserved_margin, initial_stop_loss=order.stop_loss,
            stop_loss=order.stop_loss, take_profit=order.take_profit, entry_fee=entry_fee,
            fees=entry_fee, opening_candle_time=candle.time,
            initial_take_profit=order.take_profit,
            tp_sl_policy_json=order.tp_sl_policy_json,
            strategy=order.strategy, exchange=order.exchange,
            market_type=order.market_type, risk_reward=order.risk_reward,
        )
        if hasattr(self._repository, "commit_fill_order_async"):
            try:
                await self._repository.commit_fill_order_async(
                    order=order,
                    position=position,
                    balance=balance,
                )
            except Exception:
                order.status = prev_order_status
                order.filled_price = prev_filled_price
                order.filled_at = prev_filled_at
                balance.reserved_margin = prev_reserved
                balance.fees = prev_fees
                balance.recalculate()
                balance.version = prev_version
                balance.updated_at = prev_updated_at
                raise
        else:
            self._repository.add_position(position)
        return position

    async def close_position(self, *, position: VirtualPosition, exit_price: Decimal, reason: ExitReason, _locked: bool = False) -> bool:
        if not _locked:
            async with self._lock:
                return await self.close_position(position=position, exit_price=exit_price, reason=reason, _locked=True)
        if position.status is not VirtualPositionStatus.OPEN:
            return False
        exit_price = decimal(exit_price)
        gross = self._gross_pnl(position, exit_price)
        exit_fee = fee(price=exit_price, quantity=position.quantity, rate=self._exit_fee_rate)

        balance = self._repository.balance(position.slot_id)
        prev_status = position.status
        prev_closed_at = position.closed_at
        prev_exit_price = position.exit_price
        prev_exit_reason = position.exit_reason
        prev_gross = position.gross_pnl
        prev_exit_fee = position.exit_fee
        prev_pos_fees = position.fees
        prev_realized = position.realized_pnl
        prev_reserved = balance.reserved_margin
        prev_bal_realized = balance.realized_pnl
        prev_bal_fees = balance.fees
        prev_version = balance.version
        prev_updated_at = balance.updated_at

        position.status = VirtualPositionStatus.CLOSED
        position.closed_at = utcnow()
        position.exit_price = exit_price
        position.exit_reason = reason
        position.gross_pnl = gross
        position.exit_fee = exit_fee
        position.fees = position.entry_fee + exit_fee
        position.realized_pnl = gross - position.fees
        balance.reserved_margin -= position.margin
        balance.realized_pnl += gross
        balance.fees += exit_fee
        balance.recalculate()

        if hasattr(self._repository, "commit_close_position_async"):
            try:
                await self._repository.commit_close_position_async(
                    position=position,
                    balance=balance,
                )
            except Exception:
                position.status = prev_status
                position.closed_at = prev_closed_at
                position.exit_price = prev_exit_price
                position.exit_reason = prev_exit_reason
                position.gross_pnl = prev_gross
                position.exit_fee = prev_exit_fee
                position.fees = prev_pos_fees
                position.realized_pnl = prev_realized
                balance.reserved_margin = prev_reserved
                balance.realized_pnl = prev_bal_realized
                balance.fees = prev_bal_fees
                balance.recalculate()
                balance.version = prev_version
                balance.updated_at = prev_updated_at
                raise
        return True

    def count_open_positions_for_slot(self, slot_id: str) -> int:
        return self._repository.count_open_positions_for_slot(slot_id)

    def count_executed_trades_for_slot(self, slot_id: str) -> int:
        return self._repository.count_executed_trades_for_slot(slot_id)

    def has_open_position_or_pending_order(
        self,
        *,
        slot_id: str,
        symbol: str,
        idempotency_key: str | None = None,
    ) -> bool:
        return self._repository.has_open_position_or_pending_order(
            slot_id=slot_id,
            symbol=symbol,
            idempotency_key=idempotency_key,
        )

    def get_available_balance(self, slot_id: str | None = None) -> Decimal:
        """Retourne le solde virtuel disponible (par slot si configuré, sinon compte historique)."""
        bal = self._repository.balance(slot_id)
        return bal.available_balance if bal.available_balance is not None else Decimal("0")

    def get_balance(self, slot_id: str | None = None) -> VirtualBalance:
        """Retourne la balance Paper (par slot si configuré, sinon compte historique)."""
        return self._repository.balance(slot_id)

    def recover(self):
        """Expose l'état Paper ; aucune synchronisation Bybit n'est possible ici."""
        return self._repository.recover()

    @staticmethod
    def unrealized_pnl(position: VirtualPosition, mark_price: Decimal | float | str) -> Decimal:
        return PaperExecutionEngine._gross_pnl(position, decimal(mark_price))

    @staticmethod
    def _gross_pnl(position: VirtualPosition, exit_price: Decimal) -> Decimal:
        if position.side is TradeSide.BUY:
            return (exit_price - position.entry_price) * position.quantity
        return (position.entry_price - exit_price) * position.quantity

    @staticmethod
    def _hits_entry(order: VirtualOrder, candle: Candle) -> bool:
        return decimal(candle.low) <= order.requested_price if order.side is TradeSide.BUY else decimal(candle.high) >= order.requested_price

    @staticmethod
    def _exit_for_candle(position: VirtualPosition, candle: Candle) -> tuple[ExitReason | None, Decimal | None]:
        # Stop prioritaire si SL et TP sont tous deux atteints dans la même candle.
        if position.side is TradeSide.BUY:
            if decimal(candle.low) <= position.stop_loss:
                return ExitReason.STOP_LOSS, position.stop_loss
            if decimal(candle.high) >= position.take_profit:
                return ExitReason.TAKE_PROFIT, position.take_profit
        else:
            if decimal(candle.high) >= position.stop_loss:
                return ExitReason.STOP_LOSS, position.stop_loss
            if decimal(candle.low) <= position.take_profit:
                return ExitReason.TAKE_PROFIT, position.take_profit
        return None, None

    def _refresh_unrealized(self, *, mark_prices: dict[str, Decimal]) -> None:
        balance = self._repository.balance()
        balance.unrealized_pnl = sum(
            (self.unrealized_pnl(position, mark_prices[position.symbol]) for position in self._repository.open_positions() if position.symbol in mark_prices),
            Decimal("0"),
        )
        balance.recalculate()
