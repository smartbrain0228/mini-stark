from __future__ import annotations

from typing import Any

from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes
from telegram.menus import TelegramMenus


class TradingCommands:
    """
    Commandes liées au trading et aux positions.
    Délègue la présentation et les actions à DashboardManager.
    """

    def __init__(self, dashboard_manager: Any | None = None) -> None:
        self._dashboard = dashboard_manager

    def set_dashboard_manager(self, dashboard_manager: Any) -> None:
        self._dashboard = dashboard_manager

    async def positions(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche la liste des positions ouvertes avec boutons d'action.
        """
        if self._dashboard is not None:
            await self._dashboard.show_positions(update, "all")
        else:
            if update.message is not None:
                await update.message.reply_text("📂 Aucune position ouverte.")

    async def trades(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche les derniers trades clôturés.
        """
        if self._dashboard is not None:
            await self._dashboard.show_trades(update, "today")
        else:
            if update.message is not None:
                await update.message.reply_text("📈 Aucun trade enregistré.")

    async def close(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche le menu de clôture manuelle des positions ouvertes.
        """
        if self._dashboard is not None:
            await self._dashboard.show_positions(update, "all")
        else:
            if update.message is not None:
                await update.message.reply_text("❌ Clôture non disponible.")

    async def close_all(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Avertit l'utilisateur concernant la clôture globale.
        """
        text = (
            "🛑 <b>CLÔTURE GLOBALE DES POSITIONS</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "Pour clôturer des positions ouvertes, sélectionnez chaque position "
            "individuellement dans le menu <code>/positions</code> afin d'en valider "
            "la sortie en toute sécurité.\n\n"
            "Pour suspendre tous les nouveaux ordres, utilisez l'<b>Emergency Stop</b> dans <code>/status</code>."
        )
        if update.message is not None:
            await update.message.reply_text(
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=TelegramMenus.back_to_dashboard_menu(),
            )

    async def open(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Information sur l'ouverture de positions.
        """
        text = (
            "ℹ️ <b>OUVERTURE DE POSITIONS</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "Les ouvertures d'ordres sont gérées de façon algorithmique par le moteur "
            "selon les signaux SMC et les règles du RiskManager.\n\n"
            "• En mode <b>AUTO</b> : l'ordre est passé automatiquement dès détection d'un signal READY validé.\n"
            "• En mode <b>MANUAL</b> : un message avec boutons de confirmation vous est envoyé pour chaque signal."
        )
        if update.message is not None:
            await update.message.reply_text(
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=TelegramMenus.back_to_dashboard_menu(),
            )