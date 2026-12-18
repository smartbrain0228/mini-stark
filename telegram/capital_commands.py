"""
telegram/capital_commands.py

Gestionnaire des commandes et callbacks Telegram pour le rapport de capital instantané.
Isolation stricte DEMO / LIVE, protection par authentification et gestion robuste des erreurs.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import logging
from typing import TYPE_CHECKING, Any

from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes

from config.trading_mode import TradingEnvironment
from telegram.auth import is_authorized
from telegram.menus import TelegramMenus

if TYPE_CHECKING:
    from execution.capital_service import CapitalReportData, CapitalReportService

logger = logging.getLogger(__name__)


def _format_environment_block(data: CapitalReportData) -> list[str]:
    """Formate le bloc financier d'un environnement (DEMO ou LIVE)."""
    is_live = data.environment == TradingEnvironment.LIVE
    badge = "🟥" if is_live else "🟦"
    env_title = "LIVE (Production)" if is_live else "DEMO (Testnet)"

    lines: list[str] = [
        f"{badge} <b>{env_title}</b>",
        "━━━━━━━━━━━━━━━━━━━━",
    ]

    # 1. Capital disponible
    if data.exchange_status_ok and data.exchange_available_balance is not None:
        lines.append(f"• Disponible : <code>{data.exchange_available_balance:.2f} USDT</code>")
    else:
        err = f" ({data.error_message})" if data.error_message else ""
        lines.append(f"• Disponible : <i>⚠️ Données indisponibles{err}</i>")

    # 2. Capital engagé (marge des positions ouvertes)
    lines.append(
        f"• Engagé : <code>{data.capital_engaged:.2f} USDT</code> "
        f"({data.open_positions_count} pos)"
    )

    # 3. Capital alloué (slots actuellement actifs)
    lines.append(
        f"• Alloué : <code>{data.capital_allocated:.2f} USDT</code> "
        f"({data.active_slots_count} slots actifs)"
    )

    # 4. Capital maximum autorisé/configuré (ensemble des slots du mode)
    lines.append(
        f"• Maximum : <code>{data.capital_max_total:.2f} USDT</code> "
        f"({data.total_slots_count} slots config)"
    )

    # 5. Profit réalisé (historique clôturé)
    if data.realized_pnl is not None:
        pnl_sign = "+" if data.realized_pnl >= 0 else ""
        lines.append(f"• Profit réalisé : <code>{pnl_sign}{data.realized_pnl:.2f} USDT</code>")
    else:
        lines.append("• Profit réalisé : <i>⚠️ Données indisponibles</i>")

    # 6. PnL non réalisé (floating en cours)
    if data.exchange_status_ok and data.unrealized_pnl is not None:
        unr_sign = "+" if data.unrealized_pnl >= 0 else ""
        lines.append(f"• PnL non réalisé : <code>{unr_sign}{data.unrealized_pnl:.2f} USDT</code>")
    else:
        lines.append("• PnL non réalisé : <i>⚠️ Données indisponibles</i>")

    return lines


def format_capital_overview_message(
    demo_data: CapitalReportData,
    live_data: CapitalReportData,
) -> str:
    """
    Formate la vue d'ensemble du capital avec DEMO et LIVE strictement séparés.
    AUCUNE fusion ou somme DEMO + LIVE n'est effectuée.
    """
    lines: list[str] = [
        "💰 <b>CAPITAL</b>",
        "",
    ]
    lines.extend(_format_environment_block(demo_data))
    lines.append("")
    lines.extend(_format_environment_block(live_data))
    lines.append("")
    lines.append("━━━━━━━━━━━━━━━━━━━━")

    snap_time = max(demo_data.generated_at, live_data.generated_at)
    lines.append(f"🕐 <i>Snapshot : {snap_time.strftime('%d/%m/%Y %H:%M:%S')} UTC</i>")

    return "\n".join(lines)


def format_capital_report_message(data: CapitalReportData) -> str:
    """
    Formate le rapport détaillé d'un environnement unique (DEMO ou LIVE).
    """
    is_live = data.environment == TradingEnvironment.LIVE
    badge = "🟥" if is_live else "🟦"
    env_title = "LIVE (Production)" if is_live else "DEMO (Testnet)"

    lines: list[str] = [
        f"💰 <b>RAPPORT CAPITAL — {badge} {env_title}</b>",
        "━━━━━━━━━━━━━━━━━━━━",
        "",
        "🏦 <b>SOLDE EXCHANGE</b>",
    ]

    if data.exchange_status_ok:
        total_str = (
            f"{data.total_balance:.2f} USDT"
            if data.total_balance is not None
            else "0.00 USDT"
        )
        avail_str = (
            f"{data.exchange_available_balance:.2f} USDT"
            if data.exchange_available_balance is not None
            else "0.00 USDT"
        )
        lines.append(f"• Total Wallet : <code>{total_str}</code>")
        lines.append(f"• Disponible Exchange : <code>{avail_str}</code>")
    else:
        err = f" ({data.error_message})" if data.error_message else ""
        lines.append(f"• ⚠️ <i>Solde Exchange indisponible{err}</i>")

    lines.append("")
    lines.append("📊 <b>ALLOCATION & CAPACITÉ</b>")
    lines.append(
        f"• Alloué ({data.active_slots_count} slots actifs) : <code>{data.capital_allocated:.2f} USDT</code>"
    )
    lines.append(
        f"• Maximum ({data.total_slots_count} slots config) : <code>{data.capital_max_total:.2f} USDT</code>"
    )
    if data.capital_outside_allocation is not None:
        lines.append(
            f"• Hors Allocation : <code>{data.capital_outside_allocation:.2f} USDT</code>"
        )
    else:
        lines.append("• Hors Allocation : <i>⚠️ Non calculable (solde indisponible)</i>")

    lines.append("")
    lines.append(f"📈 <b>POSITIONS ({data.open_positions_count} en cours)</b>")
    lines.append(
        f"• Capital Engagé (Marge) : <code>{data.capital_engaged:.2f} USDT</code>"
    )
    lines.append(
        f"• Capital Non Engagé : <code>{data.capital_unengaged:.2f} USDT</code>"
    )

    lines.append("")
    lines.append("📉 <b>PNL</b>")
    if data.realized_pnl is not None:
        pnl_sign = "+" if data.realized_pnl >= 0 else ""
        lines.append(
            f"• Réalisé (Historique) : <code>{pnl_sign}{data.realized_pnl:.2f} USDT</code>"
        )
    else:
        lines.append("• Réalisé (Historique) : <i>⚠️ Données indisponibles</i>")

    if data.exchange_status_ok and data.unrealized_pnl is not None:
        unr_sign = "+" if data.unrealized_pnl >= 0 else ""
        lines.append(
            f"• En cours (Floating) : <code>{unr_sign}{data.unrealized_pnl:.2f} USDT</code>"
        )
    else:
        lines.append("• En cours (Floating) : <i>⚠️ Données indisponibles</i>")

    if data.total_pnl is not None:
        tot_sign = "+" if data.total_pnl >= 0 else ""
        lines.append(f"• Total : <b>{tot_sign}{data.total_pnl:.2f} USDT</b>")

    lines.append("")
    lines.append("━━━━━━━━━━━━━━━━━━━━")
    lines.append(
        f"🕐 <i>Snapshot : {data.generated_at.strftime('%d/%m/%Y %H:%M:%S')} UTC</i>"
    )

    return "\n".join(lines)


def format_account_summary_block(env_label: str, snapshot: Any | None, error: str | None = None) -> str:
    """Formate le bloc capital d'un environnement à partir d'un EnvironmentSnapshotDTO."""
    if error is not None:
        return f"<b>{env_label}</b>\n❌ Données indisponibles ({error})"
    if snapshot is None:
        return f"<b>{env_label}</b>\n⚠️ Données indisponibles"

    acc = getattr(snapshot, "summary", None)
    if acc is None:
        return f"<b>{env_label}</b>\n⚠️ Données indisponibles"

    if getattr(acc, "is_quarantined", False):
        err = getattr(acc, "error_message", None) or "Quarantaine"
        return f"<b>{env_label}</b>\n🚨 Quarantaine : {err}"

    if not getattr(snapshot, "source_ok", False) and not getattr(acc, "source_ok", False):
        err = getattr(snapshot, "error_message", None) or getattr(acc, "error_message", None)
        suffix = f" ({err})" if err else ""
        return f"<b>{env_label}</b>\n⚠️ Données indisponibles{suffix}"

    def _fmt(val: Any) -> str:
        if val is None:
            return "Indisponible"
        return f"{Decimal(str(val)):,.2f} USDT"

    lines = [
        f"<b>{env_label}</b>",
        f"• Capital initial : <b>{_fmt(acc.initial_balance)}</b>",
        f"• Solde total : <b>{_fmt(acc.total_balance)}</b>",
        f"• Solde disponible : <b>{_fmt(acc.available_balance)}</b>",
        f"• Marge réservée : <b>{_fmt(acc.reserved_margin)}</b>",
        f"• PnL réalisé : <b>{_fmt(acc.realized_pnl)}</b>",
        f"• PnL non réalisé : <b>{_fmt(acc.unrealized_pnl)}</b>",
        f"• Equity totale : <b>{_fmt(acc.equity)}</b>",
    ]
    return "\n".join(lines)


class CapitalCommands:
    """
    Contrôleur des commandes et callbacks Telegram pour la consultation du capital.
    """

    def __init__(self) -> None:
        self._capital_service: CapitalReportService | None = None
        self._trading_read_service: Any | None = None

    def set_capital_service(self, service: CapitalReportService) -> None:
        self._capital_service = service

    def set_trading_read_service(self, service: Any) -> None:
        self._trading_read_service = service

    async def show_capital_report(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        view_mode: str = "all",
        environment: TradingEnvironment | None = None,
    ) -> None:
        """
        Génère et affiche la vue de capital.
        - view_mode='all' : vue complète PAPER + DEMO + LIVE séparés
        - view_mode='paper' : vue détaillée PAPER
        - view_mode='demo' : vue détaillée DEMO
        - view_mode='live' : vue détaillée LIVE
        """
        if not is_authorized(update):
            if update.callback_query:
                await update.callback_query.answer("Accès non autorisé.", show_alert=True)
            elif update.message:
                await update.message.reply_text("⛔ Accès non autorisé.")
            return

        if self._capital_service is None and self._trading_read_service is None:
            msg = "⚠️ Service de rapport de capital non initialisé."
            if update.message:
                await update.message.reply_text(msg)
            elif update.callback_query:
                await update.callback_query.answer(msg, show_alert=True)
            return

        # Rétro-compatibilité si environment est fourni explicitement
        if environment is not None and view_mode == "all":
            if environment == TradingEnvironment.PAPER:
                view_mode = "paper"
            elif environment == TradingEnvironment.LIVE:
                view_mode = "live"
            else:
                view_mode = "demo"

        try:
            if self._trading_read_service is not None:
                if view_mode == "paper":
                    snap = await self._trading_read_service.get_environment_snapshot(
                        TradingEnvironment.PAPER
                    )
                    text = (
                        "💰 <b>ÉTAT DU CAPITAL — PAPER</b>\n\n"
                        + format_account_summary_block("📝 PAPER (Virtuel)", snap)
                    )
                    reply_markup = TelegramMenus.capital_menu(view_mode="paper")
                elif view_mode == "demo":
                    snap = await self._trading_read_service.get_environment_snapshot(
                        TradingEnvironment.DEMO
                    )
                    text = (
                        "💰 <b>ÉTAT DU CAPITAL — DEMO</b>\n\n"
                        + format_account_summary_block("🧪 DEMO (OKX Sandbox)", snap)
                    )
                    reply_markup = TelegramMenus.capital_menu(view_mode="demo")
                elif view_mode == "live":
                    snap = await self._trading_read_service.get_environment_snapshot(
                        TradingEnvironment.LIVE
                    )
                    text = (
                        "💰 <b>ÉTAT DU CAPITAL — LIVE</b>\n\n"
                        + format_account_summary_block("🔴 LIVE (Réel)", snap)
                    )
                    reply_markup = TelegramMenus.capital_menu(view_mode="live")
                else:
                    blocks: list[str] = [
                        "💰 <b>ÉTAT GLOBAL DU CAPITAL</b>\n<i>Environnements strictement isolés</i>"
                    ]
                    for env, label in (
                        (TradingEnvironment.PAPER, "📝 PAPER (Virtuel)"),
                        (TradingEnvironment.DEMO, "🧪 DEMO (OKX Sandbox)"),
                        (TradingEnvironment.LIVE, "🔴 LIVE (Réel)"),
                    ):
                        try:
                            snap = await self._trading_read_service.get_environment_snapshot(env)
                            blocks.append(format_account_summary_block(label, snap))
                        except Exception as env_exc:
                            blocks.append(
                                format_account_summary_block(label, None, error=str(env_exc))
                            )
                    text = "\n\n".join(blocks)
                    reply_markup = TelegramMenus.capital_menu(view_mode="all")
            else:
                if view_mode == "paper":
                    text = (
                        "💰 <b>ÉTAT DU CAPITAL — PAPER</b>\n\n"
                        "⚠️ Service de lecture PAPER non initialisé."
                    )
                    reply_markup = TelegramMenus.capital_menu(view_mode="paper")
                elif view_mode == "demo":
                    demo_data = await self._capital_service.get_capital_report(
                        TradingEnvironment.DEMO
                    )
                    text = format_capital_report_message(demo_data)
                    reply_markup = TelegramMenus.capital_menu(view_mode="demo")
                elif view_mode == "live":
                    live_data = await self._capital_service.get_capital_report(
                        TradingEnvironment.LIVE
                    )
                    text = format_capital_report_message(live_data)
                    reply_markup = TelegramMenus.capital_menu(view_mode="live")
                else:  # view_mode == "all"
                    demo_data = await self._capital_service.get_capital_report(
                        TradingEnvironment.DEMO
                    )
                    live_data = await self._capital_service.get_capital_report(
                        TradingEnvironment.LIVE
                    )
                    text = format_capital_overview_message(demo_data, live_data)
                    reply_markup = TelegramMenus.capital_menu(view_mode="all")

            if update.callback_query:
                await update.callback_query.answer()
                try:
                    await update.callback_query.edit_message_text(
                        text=text,
                        reply_markup=reply_markup,
                        parse_mode=ParseMode.HTML,
                    )
                except Exception:
                    # Message identique ou modification non autorisée par Telegram
                    pass
            elif update.message:
                await update.message.reply_text(
                    text=text,
                    reply_markup=reply_markup,
                    parse_mode=ParseMode.HTML,
                )
        except Exception as exc:
            logger.error(
                f"[CapitalCommands] Erreur lors de la génération du rapport : {exc}",
                exc_info=True,
            )
            err_msg = f"❌ Erreur lors de la consultation du capital : {exc}"
            if update.callback_query:
                await update.callback_query.answer(err_msg, show_alert=True)
            elif update.message:
                await update.message.reply_text(err_msg)

    async def handle_callback(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Traite les clics sur les boutons inline de capital.
        Callbacks supportés :
        - capital_refresh:all | demo | live
        - capital_view:all | demo | live
        """
        query = update.callback_query
        if not query or not query.data:
            return

        if not is_authorized(update):
            await query.answer("Accès non autorisé.", show_alert=True)
            return

        data = query.data
        if data.startswith("capital_refresh:"):
            view_mode = data.split(":", 1)[1]
            await self.show_capital_report(update, context, view_mode=view_mode)
        elif data.startswith("capital_view:"):
            view_mode = data.split(":", 1)[1]
            await self.show_capital_report(update, context, view_mode=view_mode)
