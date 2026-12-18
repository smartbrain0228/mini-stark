"""
telegram/telegram_templates.py

Templates et formateurs de messages Telegram pour les notifications runtime du bot.
Module pur de rendu textuel (aucun appel réseau, aucune dépendance externe).
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any


def format_htf_bias(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    bias: str,
    timeframe: str,
) -> str:
    """Template pour la confirmation du HTF Bias."""
    return (
        f"🧠 <b>SMC — {symbol}</b>\n"
        f"<b>HTF Bias confirmé</b>\n\n"
        f"Direction : <b>{bias.upper()}</b>\n"
        f"Timeframe : {timeframe}\n"
        f"Slot : <code>{slot_id}</code> ({mode.upper()})"
    )


def format_liquidity_sweep(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    side: str,
    swept_price: float | Decimal | None = None,
) -> str:
    """Template pour la confirmation d'un Liquidity Sweep."""
    direction = "BUY" if str(side).upper() in ("BUY", "BULLISH") else "SELL"
    liquidity_target = "sell-side" if direction == "BUY" else "buy-side"
    price_info = f"\nNiveau balayé : {float(swept_price):.4f}" if swept_price is not None else ""
    return (
        f"💧 <b>LIQUIDITY SWEEP</b>\n\n"
        f"<b>{symbol}</b>\n"
        f"Direction : <b>{direction}</b>\n"
        f"Sweep confirmé sur la liquidité {liquidity_target}.{price_info}\n"
        f"Slot : <code>{slot_id}</code> ({mode.upper()})"
    )


def format_mss(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    bias: str,
    pivot_price: float | Decimal | None = None,
) -> str:
    """Template pour la confirmation d'un Market Structure Shift (MSS)."""
    label = "Bullish" if str(bias).upper() in ("BUY", "BULLISH") else "Bearish"
    pivot_info = f"\nPivot cassé : {float(pivot_price):.4f}" if pivot_price is not None else ""
    return (
        f"🔄 <b>MSS CONFIRMED</b>\n\n"
        f"<b>{symbol}</b>\n"
        f"{label} Market Structure Shift confirmé.{pivot_info}\n"
        f"Slot : <code>{slot_id}</code> ({mode.upper()})"
    )


def format_fvg(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    bias: str,
    lower_price: float | Decimal | None = None,
    upper_price: float | Decimal | None = None,
) -> str:
    """Template pour la confirmation d'un Fair Value Gap (FVG)."""
    range_info = ""
    if lower_price is not None and upper_price is not None:
        range_info = f"\nZone : [{float(lower_price):.4f} - {float(upper_price):.4f}]"
    return (
        f"🟦 <b>FVG CONFIRMED</b>\n\n"
        f"<b>{symbol}</b>\n"
        f"Fair Value Gap confirmé.{range_info}\n"
        f"Slot : <code>{slot_id}</code> ({mode.upper()})"
    )


def format_signal_ready(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    strategy: str,
    timeframe: str,
    side: str,
    entry_price: float | Decimal,
    stop_loss: float | Decimal,
    take_profit: float | Decimal,
    reward_risk_ratio: float | Decimal | None = None,
) -> str:
    """Template pour la confirmation d'un signal READY."""
    rr_str = f"{float(reward_risk_ratio):.2f}" if reward_risk_ratio is not None else "N/A"
    return (
        f"🚀 <b>SIGNAL READY</b>\n\n"
        f"<b>{symbol}</b>\n"
        f"Strategy : {strategy} ({timeframe})\n"
        f"Direction : <b>{str(side).upper()}</b>\n\n"
        f"Entry : {float(entry_price):.4f}\n"
        f"SL : {float(stop_loss):.4f}\n"
        f"TP : {float(take_profit):.4f}\n"
        f"RR : 1:{rr_str}\n"
        f"Slot : <code>{slot_id}</code> ({mode.upper()})"
    )


def format_trade_opened(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    strategy: str,
    side: str,
    entry_price: float | Decimal,
    stop_loss: float | Decimal,
    take_profit: float | Decimal,
    quantity: float | Decimal,
    reward_risk_ratio: float | Decimal | None = None,
) -> str:
    """Template pour l'ouverture effective d'une position."""
    rr_str = f"{float(reward_risk_ratio):.2f}" if reward_risk_ratio is not None else "N/A"
    return (
        f"🟢 <b>POSITION OPENED</b>\n\n"
        f"<b>{symbol}</b> — <b>{str(side).upper()}</b>\n"
        f"Mode : <b>{mode.upper()}</b> (<code>{slot_id}</code>)\n"
        f"Strategy : {strategy}\n\n"
        f"Entry : {float(entry_price):.4f}\n"
        f"Quantity : {float(quantity):.4f}\n"
        f"Stop Loss : {float(stop_loss):.4f}\n"
        f"Take Profit : {float(take_profit):.4f}\n"
        f"RR : 1:{rr_str}"
    )


def format_break_even(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    side: str,
    entry_price: float | Decimal,
    old_sl: float | Decimal,
    new_sl: float | Decimal,
    current_price: float | Decimal | None = None,
) -> str:
    """Template pour l'activation confirmée du Break-Even."""
    price_info = f"\n1R atteint : {float(current_price):.4f}" if current_price is not None else ""
    return (
        f"🛡️ <b>BREAK-EVEN ACTIVATED</b>\n\n"
        f"<b>{symbol}</b> — <b>{str(side).upper()}</b>\n"
        f"Slot : <code>{slot_id}</code> ({mode.upper()})\n\n"
        f"Entry : {float(entry_price):.4f}{price_info}\n\n"
        f"SL :\n"
        f"<b>{float(old_sl):.4f} → {float(new_sl):.4f}</b>\n\n"
        f"Risk initial protégé."
    )


def format_trailing_sl(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    side: str,
    old_sl: float | Decimal,
    new_sl: float | Decimal,
    entry_price: float | Decimal | None = None,
) -> str:
    """Template pour le déplacement confirmé du Trailing SL."""
    diff = abs(float(new_sl) - float(old_sl))
    return (
        f"📈 <b>TRAILING SL UPDATED</b>\n\n"
        f"<b>{symbol}</b> — <b>{str(side).upper()}</b>\n"
        f"Slot : <code>{slot_id}</code> ({mode.upper()})\n\n"
        f"Structure SMC favorable confirmée.\n\n"
        f"SL :\n"
        f"<b>{float(old_sl):.4f} → {float(new_sl):.4f}</b>\n\n"
        f"Protection ajustée : +{diff:.4f}"
    )


def format_dynamic_tp(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    side: str,
    old_tp: float | Decimal,
    new_tp: float | Decimal,
) -> str:
    """Template pour l'extension confirmée du Dynamic Take Profit."""
    diff = abs(float(new_tp) - float(old_tp))
    return (
        f"🎯 <b>DYNAMIC TP EXTENDED</b>\n\n"
        f"<b>{symbol}</b> — <b>{str(side).upper()}</b>\n"
        f"Slot : <code>{slot_id}</code> ({mode.upper()})\n\n"
        f"Nouvelle structure SMC favorable confirmée.\n\n"
        f"TP :\n"
        f"<b>{float(old_tp):.4f} → {float(new_tp):.4f}</b>\n\n"
        f"Extension favorable : +{diff:.4f}"
    )


def format_trade_closed(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    strategy: str,
    side: str,
    entry_price: float | Decimal,
    exit_price: float | Decimal,
    pnl: float | Decimal | None = None,
    pnl_percent: float | Decimal | None = None,
    reason: str = "EXIT",
) -> str:
    """Template pour la fermeture confirmée d'un trade."""
    pnl_val = float(pnl) if pnl is not None else 0.0
    pnl_pct = float(pnl_percent) if pnl_percent is not None else 0.0
    icon = "🟢" if pnl_val >= 0 else "🔴"
    return (
        f"🔴 <b>POSITION CLOSED</b>\n\n"
        f"<b>{symbol}</b> — <b>{str(side).upper()}</b>\n"
        f"Mode : <b>{mode.upper()}</b> (<code>{slot_id}</code>)\n"
        f"Strategy : {strategy}\n\n"
        f"Entry : {float(entry_price):.4f}\n"
        f"Exit : {float(exit_price):.4f}\n"
        f"PnL : {icon} {pnl_val:+.2f} USDT ({pnl_pct:+.2f}%)\n"
        f"Motif : {reason}"
    )


def format_exchange_error(
    *,
    slot_id: str,
    mode: str,
    symbol: str,
    side: str,
    action_type: str,
    requested: float | Decimal | None = None,
    current: float | Decimal | None = None,
    error: str,
) -> str:
    """Template pour un échec de modification auprès de l'Exchange."""
    req_info = f"\nRequested : {float(requested):.4f}" if requested is not None else ""
    cur_info = f"\nCurrent : {float(current):.4f}" if current is not None else ""
    return (
        f"⚠️ <b>EXCHANGE UPDATE FAILED</b>\n\n"
        f"<b>{symbol}</b> — <b>{str(side).upper()}</b>\n\n"
        f"Type : {action_type}{req_info}{cur_info}\n"
        f"Exchange : Bybit\n"
        f"Mode : {mode.upper()}\n"
        f"Slot : <code>{slot_id}</code>\n\n"
        f"Erreur : <code>{error}</code>"
    )
