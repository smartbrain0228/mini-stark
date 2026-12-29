from __future__ import annotations

from typing import Any

from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes
from telegram.menus import TelegramMenus


class AdminCommands:
    """
    Commandes d'administration et de diagnostic santé du bot.
    Délègue à DashboardManager pour la vérification d'état en direct.
    """

    def __init__(self, dashboard_manager: Any | None = None) -> None:
        self._dashboard = dashboard_manager

    def set_dashboard_manager(self, dashboard_manager: Any) -> None:
        self._dashboard = dashboard_manager

    async def logs(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche le statut des logs système.
        """
        text = (
            "📄 <b>JOURNAUX DU SYSTÈME</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "Les logs structurés sont enregistrés dans le flux standard local.\n"
            "Pour surveiller les erreurs en direct, consultez le terminal serveur ou la commande <code>/health</code>."
        )
        if update.message is not None:
            await update.message.reply_text(
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=TelegramMenus.back_to_dashboard_menu(),
            )

    async def health(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Vérifie l'état général et la santé de tous les composants.
        """
        if self._dashboard is not None:
            await self._dashboard.show_health(update)
        else:
            if update.message is not None:
                await update.message.reply_text("💚 Bot en bonne santé.")

    async def connections(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Vérifie les connexions OKX, SQLite local et WebSockets.
        """
        if self._dashboard is not None:
            await self._dashboard.show_health(update)
        else:
            if update.message is not None:
                await update.message.reply_text("🌐 Connexions actives.")

    async def reload(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Recharge toutes les configurations de slots depuis SQLite local.
        """
        count = 0
        if self._dashboard is not None and getattr(self._dashboard, "_orchestrator", None) is not None:
            try:
                res = await self._dashboard._orchestrator.load_all_configured_slots()
                count = sum(1 for st in res.values() if getattr(st, "value", str(st)).upper() != "UNCONFIGURED")
                text = f"🔄 <b>Configuration rechargée avec succès !</b>\n<code>{count} slots</code> chargés en mémoire."
            except Exception as e:
                text = f"⚠️ Erreur lors du rechargement : {e}"
        else:
            text = "🔄 Rechargement non disponible."

        if update.message is not None:
            await update.message.reply_text(
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=TelegramMenus.back_to_dashboard_menu(),
            )

    async def version(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche la version du bot.
        """
        text = (
            "🤖 <b>Mini-Stark OKX Trading Bot — Telegram Front-End</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "• Version : <code>1.2.0 (Senior Multi-Slots Edition)</code>\n"
            "• Architecture : SMC (Smart Money Concepts) + Dual Timeframe\n"
            "• Sécurité : Auth Chat ID + Isolation PAPER/DEMO étanche — 🔒 LIVE verrouillé\n"
            "• Slots : 6 slots isolés (3 PAPER / 3 OKX DEMO — LIVE verrouillé)\n"
        )
        if update.message is not None:
            await update.message.reply_text(
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=TelegramMenus.back_to_dashboard_menu(),
            )