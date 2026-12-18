from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from config.trading_mode import TradingEnvironment
from execution.exchange_interface import (
    ExchangeConditionalMutationOutcome,
    ExchangeExecutionInterface,
)
from execution.order_manager import OrderManager
from risk_management.atr import calculate_atr
from risk_management.take_profit.engine import DynamicTakeProfitEngine
from risk_management.take_profit.metrics import TakeProfitMetrics
from risk_management.volatility import calculate_volatility
from strategy.models import Bias, Trade, TradeSide, TradeStatus
from strategy.smc.bos import find_bos
from strategy.smc.pivots import find_pivots


def _to_dec(value: Any) -> Decimal:
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


class TradeManager:
    """
    Gère intelligemment une position DEMO déjà ouverte en s'appuyant exclusivement
    sur `ExchangeExecutionInterface` (résultats typés OKX `ExchangeConditionalMutationOutcome`).

    Responsabilités :
    - Vérifier si le TP ou le SL est atteint (_check_exit).
    - Déplacer le Stop Loss (Break Even + Trailing SMC).
    - Adapter le trailing à la volatilité.
    - Étendre le Take Profit dans le sens favorable (Dynamic TP).
    """

    def __init__(
        self,
        order_manager: OrderManager | None = None,
        *,
        exchange_adapter: ExchangeExecutionInterface | None = None,
    ) -> None:
        self._orders = order_manager
        self._adapter: ExchangeExecutionInterface | None = exchange_adapter
        self._orchestrator: Any | None = None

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

    async def manage(
        self,
        *,
        trade: Trade,
        candles: list,
        config: Any | None = None,
    ) -> bool:
        """
        Gère intelligemment une position ouverte sur nouvelle bougie :
        1. _check_exit : vérifie si SL ou TP est atteint (prioritaire).
           Si oui, passe trade.status à CLOSED et retourne True.
        2. _break_even : déplace le SL à entry si 1R atteint.
        3. _trailing_stop : déplace le SL selon les pivots SMC.
        4. _dynamic_take_profit : étend le TP selon les règles SMC.
        Retourne True si la position est fermée, False si elle reste ouverte.
        """
        if trade.status == TradeStatus.CLOSED:
            return True

        if await self._check_exit(
            trade=trade,
            candles=candles,
        ):
            return True

        await self._break_even(
            trade=trade,
            candles=candles,
        )

        await self._trailing_stop(
            trade=trade,
            candles=candles,
            config=config,
        )

        await self._dynamic_take_profit(
            trade=trade,
            candles=candles,
            config=config,
        )

        return False

    async def _check_exit(
        self,
        *,
        trade: Trade,
        candles: list,
    ) -> bool:
        """
        Vérifie si le Stop Loss ou le Take Profit ont été atteints.
        Retourne True si la position est fermée.
        """
        if not candles:
            return False

        last = candles[-1]
        high = _to_dec(last.high)
        low = _to_dec(last.low)
        sl = _to_dec(trade.stop_loss)
        tp = _to_dec(trade.take_profit)

        closed = False

        if trade.side == TradeSide.BUY:
            if low <= sl:
                trade.exit_price = sl
                trade.status = TradeStatus.CLOSED
                trade.exit_reason = "STOP_LOSS"
                trade.closed_at = datetime.now(timezone.utc)
                closed = True
            elif high >= tp:
                trade.exit_price = tp
                trade.status = TradeStatus.CLOSED
                trade.exit_reason = "TAKE_PROFIT"
                trade.closed_at = datetime.now(timezone.utc)
                closed = True
        else:
            if high >= sl:
                trade.exit_price = sl
                trade.status = TradeStatus.CLOSED
                trade.exit_reason = "STOP_LOSS"
                trade.closed_at = datetime.now(timezone.utc)
                closed = True
            elif low <= tp:
                trade.exit_price = tp
                trade.status = TradeStatus.CLOSED
                trade.exit_reason = "TAKE_PROFIT"
                trade.closed_at = datetime.now(timezone.utc)
                closed = True

        return closed

    async def _break_even(
        self,
        *,
        trade: Trade,
        candles: list,
    ) -> bool:
        """
        Déplace le Stop Loss au prix d'entrée lorsque le trade atteint 1R.
        Mutation mémoire uniquement après confirmation `outcome.succeeded` par OKX.
        """
        if not candles or trade.is_be_reached:
            return False

        current_price = _to_dec(candles[-1].close)
        entry_px = _to_dec(trade.entry_price)
        current_sl = _to_dec(trade.stop_loss)
        risk = abs(entry_px - current_sl)

        target_sl: Decimal | None = None
        if trade.side == TradeSide.BUY:
            if current_price >= entry_px + risk:
                target_sl = entry_px
        else:
            if current_price <= entry_px - risk:
                target_sl = entry_px

        if target_sl is None:
            return False

        old_sl = current_sl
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
                    action_type="Break-Even",
                    requested=target_sl,
                    current=old_sl,
                    error=f"s_code={outcome.s_code}: {outcome.error_message or outcome.s_msg}",
                )
                return False
        except Exception as exc:
            await self._notify_exchange_failure(
                trade=trade,
                action_type="Break-Even",
                requested=target_sl,
                current=old_sl,
                error=str(exc),
            )
            raise

        applied_sl = outcome.normalized_stop_loss if outcome.normalized_stop_loss is not None else target_sl
        trade.stop_loss = applied_sl
        trade.is_be_reached = True

        if self._orchestrator is not None and hasattr(self._orchestrator, "on_break_even_confirmed"):
            try:
                await self._orchestrator.on_break_even_confirmed(
                    trade=trade,
                    old_sl=float(old_sl),
                    new_sl=float(applied_sl),
                    current_price=float(current_price),
                )
            except Exception:
                pass

        return True

    async def _trailing_stop(
        self,
        *,
        trade: Trade,
        candles: list,
        config: Any | None = None,
    ) -> bool:
        """
        Déplace le Stop Loss selon les nouveaux pivots de la structure SMC.
        """
        if not trade.is_be_reached:
            return False

        slot_config = config
        if (
            slot_config is None
            and self._orchestrator is not None
            and hasattr(self._orchestrator, "get_slot_context")
        ):
            ctx = self._orchestrator.get_slot_context(trade.slot.slot_id)
            slot_config = ctx.config if ctx else None

        if slot_config is not None and not getattr(slot_config, "dynamic_stop_loss_enabled", True):
            return False

        volatility = calculate_volatility(candles)
        highs, lows = find_pivots(candles, window=2)

        current_sl = _to_dec(trade.stop_loss)
        move_threshold = (
            current_sl * Decimal("0.005")
            if volatility < 0.8
            else Decimal("0")
        )

        target_new_sl: Decimal | None = None
        if trade.side == TradeSide.BUY:
            valid_lows = [_to_dec(p.price) for p in lows if _to_dec(p.price) > current_sl]
            if valid_lows:
                candidate = valid_lows[-1]
                if candidate > current_sl + move_threshold:
                    target_new_sl = candidate
        else:
            valid_highs = [_to_dec(p.price) for p in highs if _to_dec(p.price) < current_sl]
            if valid_highs:
                candidate = valid_highs[-1]
                if candidate < current_sl - move_threshold:
                    target_new_sl = candidate

        if target_new_sl is None:
            return False

        old_sl = current_sl
        adapter = self._require_adapter(trade.slot)
        try:
            outcome = await adapter.modify_stop_loss(
                symbol=trade.symbol,
                stop_loss=target_new_sl,
                side=trade.side,
            )
            if not outcome.succeeded:
                await self._notify_exchange_failure(
                    trade=trade,
                    action_type="Trailing SL",
                    requested=target_new_sl,
                    current=old_sl,
                    error=f"s_code={outcome.s_code}: {outcome.error_message or outcome.s_msg}",
                )
                return False
        except Exception as exc:
            await self._notify_exchange_failure(
                trade=trade,
                action_type="Trailing SL",
                requested=target_new_sl,
                current=old_sl,
                error=str(exc),
            )
            raise

        applied_sl = (
            outcome.normalized_stop_loss
            if outcome.normalized_stop_loss is not None
            else target_new_sl
        )
        trade.stop_loss = applied_sl
        trade.last_swing_sl = applied_sl

        if self._orchestrator is not None and hasattr(self._orchestrator, "on_trailing_stop_confirmed"):
            try:
                await self._orchestrator.on_trailing_stop_confirmed(
                    trade=trade,
                    old_sl=float(old_sl),
                    new_sl=float(applied_sl),
                )
            except Exception:
                pass

        return True

    async def _dynamic_take_profit(
        self,
        *,
        trade: Trade,
        candles: list,
        config: Any | None = None,
    ) -> bool:
        """
        Étend le Take Profit dans le sens favorable selon les règles SMC / BOS.
        Transactionnel : mutation mémoire uniquement après confirmation OKX (`outcome.succeeded`).
        """
        if trade.status != TradeStatus.OPEN:
            return False

        slot_config = config
        if (
            slot_config is None
            and self._orchestrator is not None
            and hasattr(self._orchestrator, "get_slot_context")
        ):
            ctx = self._orchestrator.get_slot_context(trade.slot.slot_id)
            slot_config = ctx.config if ctx else None

        if slot_config is None or not getattr(slot_config, "dynamic_take_profit_enabled", False):
            return False

        if not candles or len(candles) < 3:
            return False

        current_price = float(candles[-1].close)
        volatility = calculate_volatility(candles)
        atr = calculate_atr(candles)
        if atr <= 0.0:
            trs = [abs(c.high - c.low) for c in candles]
            atr = (sum(trs) / len(trs)) if trs else (current_price * 0.01)

        highs, lows = find_pivots(candles, window=2)
        current_tp = _to_dec(trade.take_profit)

        candidate_tp_dec: Decimal | None = None
        if trade.side == TradeSide.BUY:
            bias = Bias.BULLISH
            bos = find_bos(candles, bias, highs, lows)
            valid_targets = [p.price for p in highs if _to_dec(p.price) > current_tp]
            if not valid_targets:
                return False
            target_price = valid_targets[-1]

            metrics = TakeProfitMetrics(
                side=Bias.BULLISH,
                entry_price=float(trade.entry_price),
                current_price=float(current_price),
                current_take_profit=float(current_tp),
                timeframe_profile=trade.timeframe_profile,
                bos=bos,
                mss=None,
                liquidity=None,
                target_price=float(target_price),
                atr=float(atr),
                volatility=float(volatility),
            )
            raw_cand = DynamicTakeProfitEngine._calculate_new_take_profit(metrics)
            if raw_cand is None:
                return False
            cand_dec = _to_dec(raw_cand)
            if cand_dec <= current_tp:
                return False
            candidate_tp_dec = cand_dec

        elif trade.side == TradeSide.SELL:
            bias = Bias.BEARISH
            bos = find_bos(candles, bias, highs, lows)
            valid_targets = [p.price for p in lows if _to_dec(p.price) < current_tp]
            if not valid_targets:
                return False
            target_price = valid_targets[-1]

            metrics = TakeProfitMetrics(
                side=Bias.BEARISH,
                entry_price=float(trade.entry_price),
                current_price=float(current_price),
                current_take_profit=float(current_tp),
                timeframe_profile=trade.timeframe_profile,
                bos=bos,
                mss=None,
                liquidity=None,
                target_price=float(target_price),
                atr=float(atr),
                volatility=float(volatility),
            )
            raw_cand = DynamicTakeProfitEngine._calculate_new_take_profit(metrics)
            if raw_cand is None:
                return False
            cand_dec = _to_dec(raw_cand)
            if cand_dec >= current_tp:
                return False
            candidate_tp_dec = cand_dec
        else:
            return False

        old_tp = current_tp
        adapter = self._require_adapter(trade.slot)
        try:
            outcome = await adapter.modify_take_profit(
                symbol=trade.symbol,
                take_profit=candidate_tp_dec,
                side=trade.side,
            )
            if not outcome.succeeded:
                await self._notify_exchange_failure(
                    trade=trade,
                    action_type="Dynamic TP",
                    requested=candidate_tp_dec,
                    current=old_tp,
                    error=f"s_code={outcome.s_code}: {outcome.error_message or outcome.s_msg}",
                )
                return False
        except Exception as exc:
            await self._notify_exchange_failure(
                trade=trade,
                action_type="Dynamic TP",
                requested=candidate_tp_dec,
                current=old_tp,
                error=str(exc),
            )
            raise

        applied_tp = (
            outcome.normalized_take_profit
            if outcome.normalized_take_profit is not None
            else candidate_tp_dec
        )
        trade.take_profit = applied_tp

        if self._orchestrator is not None and hasattr(self._orchestrator, "on_dynamic_tp_confirmed"):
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
