from __future__ import annotations

import asyncio
from typing import Any

from telegram import Bot
from telegram.error import (
    NetworkError,
    TimedOut,
)

from execution.risk_manager import CapitalException, CapitalFailureReason

import logging
logger = logging.getLogger(__name__)


def _format_slot_header(slot: Any) -> str:
    slot_id = slot.slot_id if hasattr(slot, "slot_id") else str(slot)
    mode = (
        slot.trading_mode.value.upper()
        if hasattr(slot, "trading_mode")
        else "DEMO"
    )
    prefix = f"{mode.lower()}-"
    suffix = slot_id[len(prefix):] if slot_id.lower().startswith(prefix) else slot_id
    return f"{mode}-{suffix}"


def _format_capital_rejection(
    *,
    slot_header: str,
    exc: CapitalException,
) -> str:
    """
    Génère un message de refus d'entrée structuré à partir d'une CapitalException.

    Le RiskManager reste la source de vérité : ce formateur n'effectue AUCUN
    recalcul, il affiche uniquement les valeurs embarquées dans l'exception.
    """
    if exc.reason is CapitalFailureReason.ZERO_BALANCE:
        return (
            f"⚠️ {slot_header} — Aucun capital disponible\n"
            f"Solde disponible : {exc.balance:.2f} USDT\n"
            f"Entrée refusée.\n"
            f"Aucun ordre n'a été envoyé."
        )
    available = f"{exc.balance:.2f} USDT"
    if exc.required_capital is not None:
        required = f"{exc.required_capital:.2f} USDT"
    else:
        required = "N/A"
    return (
        f"⚠️ {slot_header} — Capital insuffisant\n"
        f"Disponible : {available}\n"
        f"Capital requis : {required}\n"
        f"Entrée refusée.\n"
        f"Aucun ordre n'a été envoyé."
    )


class NotificationManager:
    """
    Responsable des notifications Telegram.
    """

    def __init__(
        self,
        *,
        bot: Bot,
        chat_id: str,
    ) -> None:

        self._bot = bot
        self._chat_id = chat_id

    async def send(
        self,
        message: str,
        parse_mode: str = "HTML",
    ) -> None:
        """
        Envoie un message Telegram avec résilience réseau.
        """
        for attempt in range(2):
            try:
                await self._bot.send_message(
                    chat_id=self._chat_id,
                    text=message,
                    parse_mode=parse_mode,
                )
                return
            except (TimedOut, NetworkError) as exc:
                if attempt == 0:
                    await asyncio.sleep(0.5)
                    continue
                logger.warning(
                    f"Notification Telegram non envoyée (timeout transitoire) : {exc}"
                )
            except Exception as exc:
                logger.error(
                    f"Notification Telegram échouée : {exc}"
                )
                return

    async def info(
        self,
        message: str,
    ) -> None:

        await self.send(
            f"ℹ️ {message}",
        )

    async def success(
        self,
        message: str,
    ) -> None:

        await self.send(
            f"✅ {message}",
        )

    async def warning(
        self,
        message: str,
    ) -> None:

        await self.send(
            f"⚠️ {message}",
        )

    async def error(
        self,
        message: str,
    ) -> None:

        await self.send(
            f"❌ {message}",
        )

    async def notify_htf_bias(
        self,
        *,
        slot_id: str,
        mode: str,
        symbol: str,
        bias: str,
        timeframe: str,
    ) -> None:
        """Notifie la confirmation d'un HTF Bias."""
        from telegram.telegram_templates import format_htf_bias
        msg = format_htf_bias(
            slot_id=slot_id,
            mode=mode,
            symbol=symbol,
            bias=bias,
            timeframe=timeframe,
        )
        await self.send(msg)

    async def notify_liquidity_sweep(
        self,
        *,
        slot_id: str,
        mode: str,
        symbol: str,
        side: str,
        swept_price: float | None = None,
    ) -> None:
        """Notifie la confirmation d'un Liquidity Sweep."""
        from telegram.telegram_templates import format_liquidity_sweep
        msg = format_liquidity_sweep(
            slot_id=slot_id,
            mode=mode,
            symbol=symbol,
            side=side,
            swept_price=swept_price,
        )
        await self.send(msg)

    async def notify_mss(
        self,
        *,
        slot_id: str,
        mode: str,
        symbol: str,
        bias: str,
        pivot_price: float | None = None,
    ) -> None:
        """Notifie la confirmation d'un MSS."""
        from telegram.telegram_templates import format_mss
        msg = format_mss(
            slot_id=slot_id,
            mode=mode,
            symbol=symbol,
            bias=bias,
            pivot_price=pivot_price,
        )
        await self.send(msg)

    async def notify_fvg(
        self,
        *,
        slot_id: str,
        mode: str,
        symbol: str,
        bias: str,
        lower_price: float | None = None,
        upper_price: float | None = None,
    ) -> None:
        """Notifie la confirmation d'un FVG."""
        from telegram.telegram_templates import format_fvg
        msg = format_fvg(
            slot_id=slot_id,
            mode=mode,
            symbol=symbol,
            bias=bias,
            lower_price=lower_price,
            upper_price=upper_price,
        )
        await self.send(msg)

    async def notify_signal_ready(
        self,
        *,
        slot_id: str,
        mode: str,
        symbol: str,
        strategy: str,
        timeframe: str,
        trade_plan: Any,
    ) -> None:
        """Notifie un signal prêt pour exécution."""
        from telegram.telegram_templates import format_signal_ready
        side_val = trade_plan.side.value if hasattr(trade_plan.side, "value") else str(trade_plan.side)
        msg = format_signal_ready(
            slot_id=slot_id,
            mode=mode,
            symbol=symbol,
            strategy=strategy,
            timeframe=timeframe,
            side=side_val,
            entry_price=trade_plan.entry_price,
            stop_loss=trade_plan.stop_loss,
            take_profit=trade_plan.take_profit,
            reward_risk_ratio=trade_plan.reward_risk_ratio,
        )
        await self.send(msg)

    async def notify_trade_opened(
        self,
        *,
        trade: Any,
    ) -> None:
        """Notifie l'ouverture effective d'une position sur l'Exchange."""
        from telegram.telegram_templates import format_trade_opened
        slot = trade.slot
        slot_id = slot.slot_id if hasattr(slot, "slot_id") else str(slot)
        mode = slot.trading_mode.value if hasattr(slot, "trading_mode") else "DEMO"
        side_val = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
        strat_name = trade.strategy.name if hasattr(trade.strategy, "name") else str(trade.strategy)
        msg = format_trade_opened(
            slot_id=slot_id,
            mode=mode,
            symbol=trade.symbol,
            strategy=strat_name,
            side=side_val,
            entry_price=trade.entry_price,
            stop_loss=trade.stop_loss,
            take_profit=trade.take_profit,
            quantity=trade.quantity,
            reward_risk_ratio=getattr(trade, "reward_risk_ratio", None),
        )
        await self.send(msg)

    async def notify_break_even(
        self,
        *,
        trade: Any,
        old_sl: float,
        new_sl: float,
        current_price: float | None = None,
    ) -> None:
        """Notifie l'activation confirmée du Break-Even."""
        from telegram.telegram_templates import format_break_even
        slot = trade.slot
        slot_id = slot.slot_id if hasattr(slot, "slot_id") else str(slot)
        mode = slot.trading_mode.value if hasattr(slot, "trading_mode") else "DEMO"
        side_val = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
        msg = format_break_even(
            slot_id=slot_id,
            mode=mode,
            symbol=trade.symbol,
            side=side_val,
            entry_price=trade.entry_price,
            old_sl=old_sl,
            new_sl=new_sl,
            current_price=current_price,
        )
        await self.send(msg)

    async def notify_trailing_sl(
        self,
        *,
        trade: Any,
        old_sl: float,
        new_sl: float,
    ) -> None:
        """Notifie le déplacement confirmé du Trailing Stop Loss."""
        from telegram.telegram_templates import format_trailing_sl
        slot = trade.slot
        slot_id = slot.slot_id if hasattr(slot, "slot_id") else str(slot)
        mode = slot.trading_mode.value if hasattr(slot, "trading_mode") else "DEMO"
        side_val = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
        msg = format_trailing_sl(
            slot_id=slot_id,
            mode=mode,
            symbol=trade.symbol,
            side=side_val,
            old_sl=old_sl,
            new_sl=new_sl,
            entry_price=trade.entry_price,
        )
        await self.send(msg)

    async def notify_dynamic_tp(
        self,
        *,
        trade: Any,
        old_tp: float,
        new_tp: float,
    ) -> None:
        """Notifie l'extension confirmée du Dynamic Take Profit."""
        from telegram.telegram_templates import format_dynamic_tp
        slot = trade.slot
        slot_id = slot.slot_id if hasattr(slot, "slot_id") else str(slot)
        mode = slot.trading_mode.value if hasattr(slot, "trading_mode") else "DEMO"
        side_val = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
        msg = format_dynamic_tp(
            slot_id=slot_id,
            mode=mode,
            symbol=trade.symbol,
            side=side_val,
            old_tp=old_tp,
            new_tp=new_tp,
        )
        await self.send(msg)

    async def notify_trade_closed(
        self,
        *,
        trade: Any,
        exit_price: float,
        reason: str = "EXIT",
    ) -> None:
        """Notifie la fermeture confirmée d'un trade."""
        from telegram.telegram_templates import format_trade_closed
        slot = trade.slot
        slot_id = slot.slot_id if hasattr(slot, "slot_id") else str(slot)
        mode = slot.trading_mode.value if hasattr(slot, "trading_mode") else "DEMO"
        side_val = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
        strat_name = trade.strategy.name if hasattr(trade.strategy, "name") else str(trade.strategy)

        pnl = getattr(trade, "pnl", None)
        pnl_percent = getattr(trade, "pnl_percent", None)
        if pnl is None and trade.entry_price and trade.quantity:
            qty = float(trade.quantity)
            entry = float(trade.entry_price)
            exit_p = float(exit_price)
            if side_val in ("BUY", "LONG"):
                pnl = (exit_p - entry) * qty
            else:
                pnl = (entry - exit_p) * qty
            if entry > 0:
                pnl_percent = (pnl / (entry * qty)) * 100

        msg = format_trade_closed(
            slot_id=slot_id,
            mode=mode,
            symbol=trade.symbol,
            strategy=strat_name,
            side=side_val,
            entry_price=trade.entry_price,
            exit_price=exit_price,
            pnl=pnl,
            pnl_percent=pnl_percent,
            reason=reason,
        )
        await self.send(msg)

    async def notify_paper_signal(
        self,
        *,
        slot_id: str,
        symbol: str,
        strategy: str,
        side: str,
        entry_price: Any,
        stop_loss: Any,
        take_profit: Any,
        reason: str = "",
    ) -> None:
        """Notifie un signal détecté sur un slot PAPER (simulation virtuelle)."""
        try:
            msg = (
                f"📝 <b>[PAPER — VIRTUEL] SIGNAL DÉTECTÉ</b>\n"
                f"• Slot : <code>{slot_id}</code>\n"
                f"• Symbole : <b>{symbol}</b> ({strategy})\n"
                f"• Direction : <b>{side}</b>\n"
                f"• Entrée : <code>{entry_price}</code>\n"
                f"• SL : <code>{stop_loss}</code> | TP : <code>{take_profit}</code>"
            )
            if reason:
                msg += f"\n• Note : {reason}"
            await self.send(msg)
        except Exception as exc:
            logger.error("[Telegram] Erreur non bloquante notify_paper_signal: %s", exc)

    async def notify_paper_order_created(self, *, order: Any) -> None:
        """Notifie la création d'un ordre virtuel PAPER."""
        try:
            slot_id = getattr(order, "slot_id", "?")
            symbol = getattr(order, "symbol", "?")
            side = getattr(getattr(order, "side", ""), "value", getattr(order, "side", "?"))
            order_type = getattr(getattr(order, "order_type", ""), "value", getattr(order, "order_type", "?"))
            price = getattr(order, "requested_price", None)
            if price is None:
                price = getattr(order, "price", None)
            qty = getattr(order, "quantity", None)
            if qty is None:
                qty = getattr(order, "qty", None)
            msg = (
                f"📝 <b>[PAPER — VIRTUEL] ORDRE VIRTUEL CRÉÉ</b>\n"
                f"• Slot : <code>{slot_id}</code>\n"
                f"• Symbole : <b>{symbol}</b> ({side} {order_type})\n"
                f"• Prix : <code>{price}</code> | Qté : <code>{qty}</code>"
            )
            await self.send(msg)
        except Exception as exc:
            logger.error("[Telegram] Erreur non bloquante notify_paper_order_created: %s", exc)

    async def notify_paper_position_opened(self, *, position: Any) -> None:
        """Notifie l'ouverture d'une position virtuelle PAPER."""
        try:
            slot_id = getattr(position, "slot_id", "?")
            symbol = getattr(position, "symbol", "?")
            side = getattr(getattr(position, "side", ""), "value", getattr(position, "side", "?"))
            entry_price = getattr(position, "entry_price", None)
            qty = getattr(position, "quantity", None)
            if qty is None:
                qty = getattr(position, "qty", None)
            sl = getattr(position, "stop_loss", None)
            tp = getattr(position, "take_profit", None)
            msg = (
                f"📝 <b>[PAPER — VIRTUEL] POSITION OUVERTE</b>\n"
                f"• Slot : <code>{slot_id}</code>\n"
                f"• Symbole : <b>{symbol}</b> ({side})\n"
                f"• Entrée : <code>{entry_price}</code> | Qté : <code>{qty}</code>\n"
                f"• SL : <code>{sl}</code> | TP : <code>{tp}</code>"
            )
            await self.send(msg)
        except Exception as exc:
            logger.error("[Telegram] Erreur non bloquante notify_paper_position_opened: %s", exc)

    async def notify_paper_position_closed(self, *, position: Any) -> None:
        """Notifie la clôture d'une position virtuelle PAPER (Take Profit / Stop Loss / autre)."""
        try:
            slot_id = getattr(position, "slot_id", "?")
            symbol = getattr(position, "symbol", "?")
            side = getattr(getattr(position, "side", ""), "value", getattr(position, "side", "?"))
            entry_price = getattr(position, "entry_price", None)
            exit_price = getattr(position, "exit_price", None)
            pnl = getattr(position, "realized_pnl", None)
            exit_reason_attr = getattr(position, "exit_reason", None)
            if exit_reason_attr is None:
                exit_reason_attr = getattr(position, "close_reason", None)
            if exit_reason_attr is not None and hasattr(exit_reason_attr, "value"):
                raw_reason = str(exit_reason_attr.value).strip() or "CLOSED"
            elif exit_reason_attr is not None and str(exit_reason_attr).strip():
                raw_reason = str(exit_reason_attr).strip()
            else:
                raw_reason = "CLOSED"
            reason_upper = raw_reason.upper()
            if "TP" in reason_upper or "TAKE_PROFIT" in reason_upper:
                header = f"📝🎯 <b>[PAPER — VIRTUEL] TAKE PROFIT ATTEINT ({raw_reason})</b>"
            elif "SL" in reason_upper or "STOP_LOSS" in reason_upper:
                header = f"📝🛑 <b>[PAPER — VIRTUEL] STOP LOSS ATTEINT ({raw_reason})</b>"
            else:
                header = f"📝 <b>[PAPER — VIRTUEL] POSITION CLÔTURÉE ({raw_reason})</b>"
            msg = (
                f"{header}\n"
                f"• Slot : <code>{slot_id}</code>\n"
                f"• Symbole : <b>{symbol}</b> ({side})\n"
                f"• Entrée : <code>{entry_price}</code> → Sortie : <code>{exit_price}</code>\n"
                f"• PnL réalisé : <b>{pnl} USDT</b>"
            )
            await self.send(msg)
        except Exception as exc:
            logger.error("[Telegram] Erreur non bloquante notify_paper_position_closed: %s", exc)

    async def notify_paper_error(self, *, slot_id: str, error: str) -> None:
        """Notifie une erreur importante PAPER (persistance SQLite ou moteur virtuel)."""
        try:
            msg = (
                f"📝⚠️ <b>[PAPER — VIRTUEL] ERREUR</b>\n"
                f"• Slot : <code>{slot_id}</code>\n"
                f"• Détail : {error}"
            )
            await self.send(msg)
        except Exception as exc:
            logger.error("[Telegram] Erreur non bloquante notify_paper_error: %s", exc)

    async def notify_exchange_error(
        self,
        *,
        slot: Any,
        symbol: str,
        side: str,
        action_type: str,
        requested: float | None = None,
        current: float | None = None,
        error: str,
    ) -> None:
        """Notifie un échec de modification/ordre sur l'Exchange."""
        from telegram.telegram_templates import format_exchange_error
        slot_id = slot.slot_id if hasattr(slot, "slot_id") else str(slot)
        mode = slot.trading_mode.value if hasattr(slot, "trading_mode") else "DEMO"
        msg = format_exchange_error(
            slot_id=slot_id,
            mode=mode,
            symbol=symbol,
            side=side,
            action_type=action_type,
            requested=requested,
            current=current,
            error=error,
        )
        await self.send(msg)

    async def notify_manual_capital_rejection(
        self,
        *,
        slot: Any,
        exc: CapitalException,
    ) -> str:
        """Formatte un message de refus MANUAL pour insuffisance de capital.

        Le prompt MANUAL initial étant édité via query.edit_message_text par
        le gestionnaire de callback, on NE renvoie PAS de nouveau message ici.
        La méthode retourne simplement le texte formaté pour remplacement du
        prompt initial (et suppression du clavier inline).
        """
        slot_header = _format_slot_header(slot)
        return _format_capital_rejection(slot_header=slot_header, exc=exc)

    async def notify_auto_capital_rejection(
        self,
        *,
        slot: Any,
        exc: CapitalException,
    ) -> None:
        """Notifie un refus d'entrée AUTO pour insuffisance de capital."""
        slot_header = _format_slot_header(slot)
        msg = _format_capital_rejection(slot_header=slot_header, exc=exc)
        await self.warning(msg)

    async def send_manual_signal_prompt(
        self,
        *,
        pending_id: str,
        slot: Slot,
        slot_config: SlotConfig,
        signal: Signal,
    ) -> int | None:
        """
        Envoie un message Telegram avec boutons InlineKeyboard (Confirmer/Rejeter)
        pour la validation d'un signal en mode MANUAL.
        """
        from telegram import InlineKeyboardButton, InlineKeyboardMarkup

        tp = signal.trade_plan
        side_val = tp.side.value if tp else "N/A"
        entry_val = tp.entry_price if tp else "N/A"
        sl_val = tp.stop_loss if tp else "N/A"
        tp_val = tp.take_profit if tp else "N/A"
        rr_val = tp.reward_risk_ratio if tp else "N/A"

        text = (
            f"🔔 <b>[SIGNAL MANUAL - VALIDATION REQUISE]</b>\n\n"
            f"📌 <b>Slot :</b> <code>{slot.slot_id}</code> ({slot.trading_mode.value.upper()})\n"
            f"🪙 <b>Actif :</b> <code>{slot_config.asset_symbol}</code>\n"
            f"📊 <b>Direction :</b> <b>{side_val}</b>\n"
            f"🎯 <b>Prix Entrée :</b> {entry_val}\n"
            f"🛑 <b>Stop Loss :</b> {sl_val}\n"
            f"🏁 <b>Take Profit :</b> {tp_val}\n"
            f"⚖️ <b>Ratio R/R :</b> {rr_val}\n"
        )
        keyboard = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("✅ CONFIRMER", callback_data=f"manual_confirm:{pending_id}"),
                InlineKeyboardButton("❌ REJETER", callback_data=f"manual_reject:{pending_id}"),
            ]
        ])

        msg = await self._bot.send_message(
            chat_id=self._chat_id,
            text=text,
            parse_mode="HTML",
            reply_markup=keyboard,
        )
        return msg.message_id
