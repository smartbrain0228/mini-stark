from __future__ import annotations

from telegram import Update
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from telegram.admin_commands import AdminCommands
from telegram.auth import require_auth
from telegram.capital_commands import CapitalCommands
from telegram.config_commands import ConfigCommands
from telegram.dashboard_manager import DashboardManager
from telegram.statistics_commands import StatisticsCommands
from telegram.system_commands import SystemCommands
from telegram.trading_commands import TradingCommands
from config.trading_mode import TradingEnvironment
from telegram.menus import TelegramMenus
from telegram.constants import ParseMode


class CommandManager:
    """
    Enregistre toutes les commandes Telegram et aiguille vers les gestionnaires spécialisés.
    """

    def __init__(
        self,
        *,
        application: Application,
    ) -> None:

        self._application = application

        self._dashboard = DashboardManager()
        self._system = SystemCommands(dashboard_manager=self._dashboard)
        self._trading = TradingCommands(dashboard_manager=self._dashboard)
        self._config = ConfigCommands()
        self._config.bind_env_context(
            getter=self._dashboard.get_active_env,
            setter=self._dashboard.set_active_env,
        )
        self._statistics = StatisticsCommands(dashboard_manager=self._dashboard)
        self._admin = AdminCommands(dashboard_manager=self._dashboard)
        self._capital = CapitalCommands()

    def set_dependencies(
        self,
        *,
        orchestrator: Any | None = None,
        execution_engine: Any | None = None,
        position_manager: Any | None = None,
        trade_repository: Any | None = None,
        signal_repository: Any | None = None,
        capital_service: Any | None = None,
        demo_gateway: Any | None = None,
        live_gateway: Any | None = None,
        spot_gateway: Any | None = None,
        spot_ws: Any | None = None,
        futures_ws: Any | None = None,
        registry: Any | None = None,
        worker: Any | None = None,
    ) -> None:
        """Transmet l'ensemble des contrats backend aux sous-gestionnaires Telegram."""
        if orchestrator is not None:
            self._config.set_orchestrator(orchestrator)
        if capital_service is not None:
            self._capital.set_capital_service(capital_service)
        if spot_ws is not None or futures_ws is not None or registry is not None:
            self._config.set_websockets(spot_ws=spot_ws, futures_ws=futures_ws, registry=registry)
        if worker is not None:
            self._config.set_worker(worker)

        self._dashboard.set_dependencies(
            orchestrator=orchestrator,
            execution_engine=execution_engine,
            position_manager=position_manager,
            trade_repository=trade_repository,
            signal_repository=signal_repository,
            capital_service=capital_service,
            demo_gateway=demo_gateway,
            live_gateway=live_gateway,
            spot_gateway=spot_gateway,
            spot_ws=spot_ws,
            futures_ws=futures_ws,
        )

    def set_capital_service(self, capital_service: Any) -> None:
        """Transmet l'instance CapitalReportService à CapitalCommands et DashboardManager."""
        self._capital.set_capital_service(capital_service)
        self._dashboard.set_dependencies(capital_service=capital_service)

    def set_trading_read_service(self, trading_read_service: Any) -> None:
        """Transmet l'instance TradingReadService à CapitalCommands et DashboardManager."""
        self._capital.set_trading_read_service(trading_read_service)
        self._dashboard.set_dependencies(trading_read_service=trading_read_service)

    def set_orchestrator(self, orchestrator: Any) -> None:
        """Transmet l'instance SlotOrchestrator à ConfigCommands et DashboardManager."""
        self._config.set_orchestrator(orchestrator)
        self._dashboard.set_dependencies(orchestrator=orchestrator)

    async def wait_for_background_syncs(self, timeout: float = 10.0) -> None:
        """Attend la fin des synchronisations de configuration en arrière-plan avant arrêt."""
        await self._config.wait_for_background_syncs(timeout=timeout)

    def set_websockets(
        self,
        *,
        spot_ws: Any | None = None,
        futures_ws: Any | None = None,
        registry: Any | None = None,
    ) -> None:
        """Transmet les instances WebSocket et le registre pour l'observabilité."""
        self._config.set_websockets(spot_ws=spot_ws, futures_ws=futures_ws, registry=registry)
        self._dashboard.set_dependencies(spot_ws=spot_ws, futures_ws=futures_ws)

    async def _slots_command_handler(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Affiche le menu de sélection de l'environnement des slots (DEMO / LIVE)."""
        demo_active = 0
        live_active = 0
        if self._dashboard._orchestrator is not None:
            loaded = self._dashboard._orchestrator.get_loaded_slots()
            for ctx in loaded.values():
                st_val = getattr(ctx.state, "value", str(ctx.state)).upper()
                if st_val in ("RUNNING", "WAITING_DATA"):
                    if ctx.slot.trading_mode == TradingEnvironment.LIVE:
                        live_active += 1
                    else:
                        demo_active += 1
        text = (
            "🎯 <b>GESTION DES SLOTS</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "Sélectionnez l'environnement à superviser :\n\n"
            f"• 🧪 <b>DEMO (Testnet) :</b> {demo_active}/10 slots actifs\n"
            f"• 🔴 <b>LIVE (Production) :</b> {live_active}/5 slots actifs\n"
        )
        markup = TelegramMenus.slots_env_menu(demo_active=demo_active, live_active=live_active)
        if update.message is not None:
            await update.message.reply_text(text=text, parse_mode=ParseMode.HTML, reply_markup=markup)

    def register(
        self,
    ) -> None:
        """
        Enregistre toutes les commandes.
        """

        # ==========================
        # System
        # ==========================

        self._application.add_handler(
            CommandHandler("start", require_auth(self._system.start))
        )

        self._application.add_handler(
            CommandHandler("stop", require_auth(self._system.stop))
        )

        self._application.add_handler(
            CommandHandler("restart", require_auth(self._system.restart))
        )

        self._application.add_handler(
            CommandHandler("status", require_auth(self._system.status))
        )

        self._application.add_handler(
            CommandHandler("help", require_auth(self._system.help))
        )

        # ==========================
        # Trading
        # ==========================

        self._application.add_handler(
            CommandHandler("positions", require_auth(self._trading.positions))
        )

        self._application.add_handler(
            CommandHandler("trades", require_auth(self._trading.trades))
        )

        self._application.add_handler(
            CommandHandler("close", require_auth(self._trading.close))
        )

        self._application.add_handler(
            CommandHandler("closeall", require_auth(self._trading.close_all))
        )

        self._application.add_handler(
            CommandHandler("open", require_auth(self._trading.open))
        )

        # ==========================
        # Configuration
        # ==========================

        self._application.add_handler(
            CommandHandler("config", require_auth(self._config.config_menu_entry))
        )

        self._application.add_handler(
            CommandHandler("slots", require_auth(self._slots_command_handler))
        )

        self._application.add_handler(
            CommandHandler("streams", require_auth(self._config.show_streams_status))
        )

        self._application.add_handler(
            CommandHandler("risk", require_auth(self._config.risk))
        )

        self._application.add_handler(
            CommandHandler("leverage", require_auth(self._config.leverage))
        )

        self._application.add_handler(
            CommandHandler("strategy", require_auth(self._config.strategy))
        )

        self._application.add_handler(
            CommandHandler("assets", require_auth(self._config.assets))
        )

        self._application.add_handler(
            CommandHandler("mode", require_auth(self._config.mode))
        )

        self._application.add_handler(
            CommandHandler("timeframe", require_auth(self._config.timeframe))
        )

        # ==========================
        # Statistiques
        # ==========================

        self._application.add_handler(
            CommandHandler("pnl", require_auth(self._statistics.pnl))
        )

        self._application.add_handler(
            CommandHandler("winrate", require_auth(self._statistics.winrate))
        )

        self._application.add_handler(
            CommandHandler("signals", require_auth(self._statistics.signals))
        )

        self._application.add_handler(
            CommandHandler("today", require_auth(self._statistics.today))
        )

        self._application.add_handler(
            CommandHandler("week", require_auth(self._statistics.week))
        )

        self._application.add_handler(
            CommandHandler("month", require_auth(self._statistics.month))
        )

        # ==========================
        # Administration
        # ==========================

        self._application.add_handler(
            CommandHandler("capital", require_auth(self._capital.show_capital_report))
        )

        self._application.add_handler(
            CommandHandler("logs", require_auth(self._admin.logs))
        )

        self._application.add_handler(
            CommandHandler("health", require_auth(self._admin.health))
        )

        self._application.add_handler(
            CommandHandler("connections", require_auth(self._admin.connections))
        )

        self._application.add_handler(
            CommandHandler("reload", require_auth(self._admin.reload))
        )

        self._application.add_handler(
            CommandHandler("version", require_auth(self._admin.version))
        )

        # ==========================
        # Callbacks (Dashboard, Configuration & Capital)
        # ==========================

        self._application.add_handler(
            CallbackQueryHandler(
                require_auth(self._dashboard.handle_callback),
                pattern="^dash_",
            )
        )

        self._application.add_handler(
            CallbackQueryHandler(
                require_auth(self._config.handle_callback),
                pattern="^cfg_",
            )
        )

        self._application.add_handler(
            CallbackQueryHandler(
                require_auth(self._capital.handle_callback),
                pattern="^capital_",
            )
        )

        # ==========================
        # Menu Buttons (ReplyKeyboardMarkup)
        # ==========================

        self._application.add_handler(
            MessageHandler(
                filters.TEXT & ~filters.COMMAND,
                require_auth(self._handle_menu_button),
            )
        )

    async def _handle_menu_button(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Traite les clics sur les boutons du menu principal (ReplyKeyboardMarkup)
        et les saisies texte personnalisées de configuration des slots.
        """
        if not update.message or not update.message.text:
            return

        text = update.message.text.strip()
        user_id = update.effective_user.id if update.effective_user else "default"

        # 1. Traitement prioritaire d'une saisie texte de configuration personnalisée
        if self._config.is_waiting_input(user_id):
            # Si l'utilisateur clique sur un bouton de menu principal, on annule la saisie en attente
            if text in (
                "▶ Start", "⏹ Stop", "📊 Status", "📈 Positions",
                "💰 Trades", "📡 Signals", "⚙ Config", "💰 Capital", "📉 PnL",
                "🛠 Admin", "❓ Help",
            ):
                self._config.cancel_waiting_input(user_id)
            else:
                handled = await self._config.handle_text_input(update, context)
                if handled:
                    return

        if text == "▶ Start":
            await self._system.start(update, context)
        elif text == "⏹ Stop":
            await self._system.stop(update, context)
        elif text == "📊 Status":
            await self._system.status(update, context)
        elif text == "📈 Positions":
            await self._trading.positions(update, context)
        elif text == "💰 Trades":
            await self._trading.trades(update, context)
        elif text == "📡 Signals":
            await self._statistics.signals(update, context)
        elif text == "⚙ Config":
            await self._config.config_menu_entry(update, context)
        elif text == "💰 Capital":
            await self._capital.show_capital_report(update, context)
        elif text == "📉 PnL":
            await self._statistics.pnl(update, context)
        elif text == "🛠 Admin":
            await self._admin.health(update, context)
        elif text == "❓ Help":
            await self._system.help(update, context)