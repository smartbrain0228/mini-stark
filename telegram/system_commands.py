from __future__ import annotations

from typing import Any

from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes
from telegram.menus import TelegramMenus


class SystemCommands:
    """
    Commandes système du bot.
    """

    def __init__(self, dashboard_manager: Any | None = None) -> None:
        self._dashboard = dashboard_manager

    def set_dashboard_manager(self, dashboard_manager: Any) -> None:
        self._dashboard = dashboard_manager

    async def start(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Démarre l'interface et affiche le Dashboard interactif complet.
        """
        if self._dashboard is not None:
            await self._dashboard.show_dashboard(update, context)
        else:
            await update.message.reply_text(
                "🟢 <b>Trading Bot MVP opérationnel.</b>",
                parse_mode=ParseMode.HTML,
                reply_markup=TelegramMenus.dashboard_menu(),
            )

    async def stop(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Propose l'arrêt d'urgence sécurisé ou l'arrêt d'un slot individuel.
        """
        if self._dashboard is not None:
            # Affiche l'écran de confirmation de l'Emergency Stop
            text = (
                "🛑 <b>ARRÊT DU BOT / EMERGENCY STOP</b>\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                "Pour arrêter un slot individuel, utilisez le menu <b>🎯 Slots</b>.\n"
                "Pour un arrêt d'urgence de tous les slots, confirmez ci-dessous :"
            )
            markup = TelegramMenus.emergency_stop_confirm_menu()
            if update.message is not None:
                await update.message.reply_text(text=text, parse_mode=ParseMode.HTML, reply_markup=markup)
        else:
            await update.message.reply_text("🛑 Arrêt du bot non configuré.")

    async def restart(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche le statut de redémarrage.
        """
        if update.message is not None:
            await update.message.reply_text(
                "🔄 Pour redémarrer le bot, rechargez les configurations via <code>/reload</code> "
                "ou utilisez le terminal de supervision du serveur.",
                parse_mode=ParseMode.HTML,
                reply_markup=TelegramMenus.back_to_dashboard_menu(),
            )

    async def status(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche le statut opérationnel via le Dashboard.
        """
        if self._dashboard is not None:
            await self._dashboard.show_dashboard(update, context)
        else:
            await update.message.reply_text("📊 Bot opérationnel.")

    async def help(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche le guide complet des commandes et des contrôles Telegram.
        """
        lines = [
            "📖 <b>GUIDE DU CENTRE DE CONTRÔLE TELEGRAM</b>",
            "━━━━━━━━━━━━━━━━━━━━",
            "Ce bot Telegram est votre terminal de trading interactif OKX (Paper & Demo).",
            "",
            "<b>NAVIGATION & SUPERVISION</b>",
            "• <code>/start</code> : Dashboard interactif principal",
            "• <code>/status</code> : État global du bot et des gateways",
            "• <code>/slots</code> : Gestion et pilotage des 6 slots isolés (3 PAPER / 3 OKX DEMO — LIVE verrouillé)",
            "• <code>/positions</code> : Consultation et clôture des positions ouvertes",
            "• <code>/signals</code> : Derniers signaux SMC générés",
            "• <code>/trades</code> : Historique des trades clôturés",
            "• <code>/capital</code> : Rapport instantané d'allocation du capital",
            "• <code>/health</code> : Bilan de santé des composants (SQLite, OKX Demo, WS)",
            "• <code>/streams</code> : État des flux WebSocket Spot et Futures",
            "",
            "<b>CONFIGURATION PROGRESSIVE</b>",
            "• <code>/config</code> : Menu interactif de modification des slots",
            "",
            "<b>SÉCURITÉ</b>",
            "• L'accès est strictement verrouillé à votre Telegram Chat ID.",
            "• Les comptes PAPER et OKX DEMO sont 100 % étanches (LIVE verrouillé).",
            "• Les confirmations sont obligatoires pour toutes les actions sensibles.",
        ]
        if update.message is not None:
            await update.message.reply_text(
                text="\n".join(lines),
                parse_mode=ParseMode.HTML,
                reply_markup=TelegramMenus.back_to_dashboard_menu(),
            )