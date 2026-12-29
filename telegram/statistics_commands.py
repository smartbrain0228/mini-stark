from __future__ import annotations

from typing import Any

from telegram import Update
from telegram.constants import ParseMode
from telegram.ext import ContextTypes
from telegram.menus import TelegramMenus


class StatisticsCommands:
    """
    Commandes des statistiques et de suivi des performances.
    Délègue à DashboardManager pour la présentation des données réelles.
    """

    def __init__(self, dashboard_manager: Any | None = None) -> None:
        self._dashboard = dashboard_manager

    def set_dashboard_manager(self, dashboard_manager: Any) -> None:
        self._dashboard = dashboard_manager

    async def pnl(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche le PnL PAPER (3 comptes isolés) et OKX DEMO séparément (aucune donnée LIVE).
        """
        if self._dashboard is not None and (
            getattr(self._dashboard, "_trading_read_service", None) is not None
            or getattr(self._dashboard, "_capital_service", None) is not None
        ):
            from config.trading_mode import TradingEnvironment
            from telegram.capital_commands import (
                format_account_summary_block,
                format_capital_report_message,
            )

            blocks: list[str] = [
                "📉 <b>PnL — MINI-STARK</b>\n"
                "<i>PAPER (3 comptes) et OKX DEMO strictement séparés — 🔒 LIVE verrouillé</i>"
            ]
            read_svc = getattr(self._dashboard, "_trading_read_service", None)
            if read_svc is not None:
                for env, label in (
                    (TradingEnvironment.PAPER, "📝 PAPER (paper-01..03)"),
                    (TradingEnvironment.DEMO, "🧪 OKX DEMO (Sandbox)"),
                ):
                    try:
                        snap = await read_svc.get_environment_snapshot(env)
                        blocks.append(format_account_summary_block(label, snap))
                    except Exception as exc:
                        blocks.append(format_account_summary_block(label, None, error=str(exc)))
            else:
                rep = await self._dashboard._capital_service.get_capital_report(TradingEnvironment.DEMO)
                blocks.append(format_capital_report_message(rep))

            text = "\n\n".join(blocks)
            markup = TelegramMenus.capital_menu(view_mode="all")
            if update.message is not None:
                await update.message.reply_text(text=text, parse_mode=ParseMode.HTML, reply_markup=markup)
        else:
            if update.message is not None:
                await update.message.reply_text("💰 Données de PnL non disponibles.")

    async def winrate(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Calcule et affiche le Win Rate réel depuis SQLite local.
        """
        if self._dashboard is not None and getattr(self._dashboard, "_trade_repository", None) is not None:
            try:
                trades = await self._dashboard._trade_repository.all()
                closed = [t for t in trades if getattr(t, "status", None) and str(t.status.value).upper() == "CLOSED"]
                total = len(closed)
                if total == 0:
                    text = "🏆 <b>WIN RATE</b>\n━━━━━━━━━━━━━━━━━━━━\n<i>Aucun trade clôturé pour calculer le win rate.</i>"
                else:
                    def _trade_pnl(t: Any) -> float:
                        raw = getattr(t, "net_pnl", None)
                        if raw is None:
                            raw = getattr(t, "pnl", None)
                        return float(raw) if raw is not None else 0.0

                    wins = sum(1 for t in closed if _trade_pnl(t) > 0)
                    wr = (wins / total) * 100.0
                    text = (
                        f"🏆 <b>PERFORMANCES & WIN RATE</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━\n"
                        f"• Total Trades : <b>{total}</b>\n"
                        f"• Gagnants : <b>{wins}</b> | Perdants : <b>{total - wins}</b>\n"
                        f"• Win Rate : <b>{wr:.1f}%</b>\n"
                    )
            except Exception as e:
                text = f"⚠️ Erreur lors du calcul du Win Rate : {e}"
        else:
            text = "🏆 Win Rate non calculable."

        if update.message is not None:
            await update.message.reply_text(text=text, parse_mode=ParseMode.HTML, reply_markup=TelegramMenus.back_to_dashboard_menu())

    async def signals(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche les signaux récents.
        """
        if self._dashboard is not None:
            await self._dashboard.show_signals(update)
        else:
            if update.message is not None:
                await update.message.reply_text("📡 Aucun signal enregistré.")

    async def today(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Trades du jour.
        """
        if self._dashboard is not None:
            await self._dashboard.show_trades(update, "today")
        else:
            if update.message is not None:
                await update.message.reply_text("📅 Aucun trade aujourd'hui.")

    async def week(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Trades de la semaine.
        """
        if self._dashboard is not None:
            await self._dashboard.show_trades(update, "week")
        else:
            if update.message is not None:
                await update.message.reply_text("📈 Aucun trade cette semaine.")

    async def month(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Trades du mois.
        """
        if self._dashboard is not None:
            await self._dashboard.show_trades(update, "month")
        else:
            if update.message is not None:
                await update.message.reply_text("📊 Aucun trade ce mois-ci.")