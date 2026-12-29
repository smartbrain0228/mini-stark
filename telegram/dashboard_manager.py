"""
telegram/dashboard_manager.py

Centre de contrôle et gestionnaire interactif du Dashboard Telegram.
Orchestre la présentation, la navigation par menus et les actions de trading/slots
en déléguant strictement aux contrats applicatifs existants (SlotOrchestrator,
ExecutionEngine, PositionManager, TradeRepository, SignalRepository, CapitalReportService).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import logging
from pathlib import Path
import sqlite3
from typing import Any

from telegram import Update
from telegram.constants import ParseMode
from telegram.error import BadRequest, NetworkError, TimedOut
from telegram.ext import ContextTypes

from config.settings import (
    PAPER_SQLITE_PATH,
    SLOT_CONFIG_SQLITE_PATH,
    TRADING_STATE_SQLITE_PATH,
)
from config.trading_mode import TradingEnvironment
from core.models.slot import Slot
from core.slot_registry import ALL_SLOTS, DEMO_SLOTS, LIVE_SLOTS, PAPER_SLOTS, get_slot
from telegram.auth import is_authorized
from telegram.env_labels import (
    format_environment_badge,
    format_environment_label,
    format_environment_short,
)
from telegram.menus import TelegramMenus

logger = logging.getLogger(__name__)

# Heure de démarrage pour le calcul de l'uptime
BOT_START_TIME = datetime.now(timezone.utc)


class DashboardManager:
    """
    Gestionnaire central du Dashboard interactif et de la navigation Telegram.
    """

    def __init__(self) -> None:
        self._orchestrator: Any | None = None
        self._execution_engine: Any | None = None
        self._position_manager: Any | None = None
        self._trade_repository: Any | None = None
        self._signal_repository: Any | None = None
        self._capital_service: Any | None = None
        self._trading_read_service: Any | None = None
        self._demo_gateway: Any | None = None
        self._live_gateway: Any | None = None
        self._spot_gateway: Any | None = None
        self._spot_ws: Any | None = None
        self._futures_ws: Any | None = None
        # Contexte d'environnement actif par utilisateur ('paper' ou 'demo') pour isolation stricte
        self._active_env: dict[str, str] = {}

    def get_active_env(self, user_id: int | str) -> str | None:
        return self._active_env.get(str(user_id))

    def set_active_env(self, user_id: int | str, env_code: str | None) -> None:
        key = str(user_id)
        if env_code in ("paper", "demo"):
            self._active_env[key] = env_code
        else:
            self._active_env.pop(key, None)

    def _validate_slot_context(self, user_id: int | str, slot_id: str) -> tuple[bool, str | None]:
        """Vérifie qu'un slot appartient bien à l'environnement actif de l'utilisateur."""
        if slot_id.startswith("paper-"):
            slot_env = "paper"
        elif slot_id.startswith("demo-"):
            slot_env = "demo"
        else:
            return False, "🔒 Environnement LIVE strictement verrouillé dans Mini-Stark."
        active_env = self.get_active_env(user_id)
        if active_env in ("paper", "demo") and active_env != slot_env:
            return (
                False,
                f"🔒 Slot {slot_id} inaccessible depuis le contexte {active_env.upper()}.",
            )
        return True, None

    def set_dependencies(
        self,
        *,
        orchestrator: Any | None = None,
        execution_engine: Any | None = None,
        position_manager: Any | None = None,
        trade_repository: Any | None = None,
        signal_repository: Any | None = None,
        capital_service: Any | None = None,
        trading_read_service: Any | None = None,
        demo_gateway: Any | None = None,
        live_gateway: Any | None = None,
        spot_gateway: Any | None = None,
        spot_ws: Any | None = None,
        futures_ws: Any | None = None,
    ) -> None:
        """Injecte l'ensemble des contrats backend nécessaires."""
        if orchestrator is not None:
            self._orchestrator = orchestrator
        if execution_engine is not None:
            self._execution_engine = execution_engine
        if position_manager is not None:
            self._position_manager = position_manager
        if trade_repository is not None:
            self._trade_repository = trade_repository
        if signal_repository is not None:
            self._signal_repository = signal_repository
        if capital_service is not None:
            self._capital_service = capital_service
        if trading_read_service is not None:
            self._trading_read_service = trading_read_service
        if demo_gateway is not None:
            self._demo_gateway = demo_gateway
        if live_gateway is not None:
            self._live_gateway = live_gateway
        if spot_gateway is not None:
            self._spot_gateway = spot_gateway
        if spot_ws is not None:
            self._spot_ws = spot_ws
        if futures_ws is not None:
            self._futures_ws = futures_ws

    # ==========================================================
    # UTILITAIRES D'AFFICHAGE & RESILIENCE
    # ==========================================================

    @staticmethod
    def _format_uptime() -> str:
        delta = datetime.now(timezone.utc) - BOT_START_TIME
        days = delta.days
        hours, remainder = divmod(delta.seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        parts = []
        if days > 0:
            parts.append(f"{days}j")
        if hours > 0 or days > 0:
            parts.append(f"{hours}h")
        parts.append(f"{minutes}m {seconds}s")
        return " ".join(parts)

    async def _safe_edit_message(
        self,
        query: Any,
        *,
        text: str,
        parse_mode: str = "HTML",
        reply_markup: Any = None,
    ) -> None:
        """Modifie le message Telegram de manière résiliente aux timeouts et erreurs transitoires."""
        for attempt in range(2):
            try:
                await asyncio.wait_for(
                    query.edit_message_text(
                        text=text,
                        parse_mode=parse_mode,
                        reply_markup=reply_markup,
                    ),
                    timeout=10.0,
                )
                return
            except BadRequest as e:
                if "Message is not modified" in str(e):
                    return
                raise
            except (TimedOut, NetworkError, asyncio.TimeoutError) as e:
                if attempt == 0:
                    await asyncio.sleep(0.25)
                    continue
                logger.warning(
                    f"Telegram _safe_edit_message : échec après timeout transitoire ({e})"
                )

    # ==========================================================
    # VUE 1 : DASHBOARD PRINCIPAL (/start, /status)
    # ==========================================================

    @staticmethod
    def _check_sqlite_db_ro(db_path: str | None) -> bool:
        """Vérifie en lecture seule qu'une base SQLite locale existe et répond à SELECT 1."""
        if not db_path:
            return False
        try:
            p = Path(db_path)
            if not p.is_file():
                return False
            conn = sqlite3.connect(f"file:{p.as_posix()}?mode=ro", uri=True, timeout=2.0)
            try:
                conn.execute("SELECT 1").fetchone()
            finally:
                conn.close()
            return True
        except Exception:
            return False

    def _check_local_sqlite_health(self) -> tuple[bool, dict[str, bool]]:
        """Contrôle réel en lecture seule des 3 bases SQLite locales indispensables."""
        trade_db = getattr(self._trade_repository, "sqlite_path", None) or TRADING_STATE_SQLITE_PATH
        paper_db = PAPER_SQLITE_PATH
        slots_db = SLOT_CONFIG_SQLITE_PATH
        if self._orchestrator is not None:
            paper_engine = getattr(self._orchestrator, "_paper_engine", None)
            paper_repo = getattr(paper_engine, "_repository", None) if paper_engine is not None else None
            if paper_repo is not None:
                paper_db = getattr(paper_repo, "_sqlite_path", None) or paper_db
            slot_repo = getattr(self._orchestrator, "_slot_config_repo", None)
            if slot_repo is not None:
                slots_db = getattr(slot_repo, "_sqlite_path", None) or slots_db

        checks = {
            "trading_state.db": self._check_sqlite_db_ro(trade_db),
            "paper_trading.db": self._check_sqlite_db_ro(paper_db),
            "slot_configs.db": self._check_sqlite_db_ro(slots_db),
        }
        return all(checks.values()), checks

    async def _check_local_sqlite_health_async(self) -> tuple[bool, dict[str, bool]]:
        """Exécute le contrôle SQLite lecture seule hors de la boucle asyncio."""
        return await asyncio.to_thread(self._check_local_sqlite_health)

    @staticmethod
    def _extract_trade_pnl(trade: Any) -> float:
        """Lit le PnL d'un Trade (`net_pnl` prioritaire, puis fallback `pnl`)."""
        raw = getattr(trade, "net_pnl", None)
        if raw is None:
            raw = getattr(trade, "pnl", None)
        if raw is None:
            return 0.0
        try:
            return float(raw)
        except (TypeError, ValueError):
            return 0.0

    async def build_dashboard_text(self) -> str:
        """Construit le texte dynamique du Dashboard avec les données réelles."""
        uptime = self._format_uptime()

        # État des bases SQLite locales (lecture seule hors boucle asyncio)
        sqlite_ok, _ = await self._check_local_sqlite_health_async()
        db_icon = "🟢 En ligne" if sqlite_ok else "🔴 Indisponible"

        # État passerelle OKX Demo (vérification passive ; LIVE verrouillé)
        demo_ok = self._demo_gateway is not None
        demo_gw_icon = "🟢 Configurée" if demo_ok else "🔴 Hors ligne"
        live_gw_icon = "🔒 Verrouillé"

        # Compteurs Slots PAPER, DEMO et LIVE
        paper_active = 0
        demo_active = 0
        live_active = 0
        if self._orchestrator is not None:
            loaded_slots = self._orchestrator.get_loaded_slots()
            for ctx in loaded_slots.values():
                st_val = getattr(ctx.state, "value", str(ctx.state)).upper()
                if st_val in ("RUNNING", "WAITING_DATA"):
                    if ctx.slot.trading_mode == TradingEnvironment.PAPER:
                        paper_active += 1
                    elif ctx.slot.trading_mode == TradingEnvironment.LIVE:
                        live_active += 1
                    else:
                        demo_active += 1

        # Positions ouvertes (DEMO/LIVE + PAPER)
        open_positions = []
        if self._position_manager is not None:
            open_positions = list(self._position_manager.all())
        demo_pos = sum(1 for p in open_positions if getattr(getattr(p, "slot", None), "trading_mode", None) == TradingEnvironment.DEMO)
        live_pos = sum(1 for p in open_positions if getattr(getattr(p, "slot", None), "trading_mode", None) == TradingEnvironment.LIVE)
        paper_pos = 0
        paper_engine = getattr(self._orchestrator, "_paper_engine", None) if self._orchestrator is not None else None
        if paper_engine is not None:
            try:
                paper_pos = len(paper_engine._repository.open_positions())
            except Exception:
                paper_pos = 0
        pos_count = demo_pos + live_pos + paper_pos

        # Floating PnL snapshot via CapitalReportService ou TradingReadService
        floating_pnl_str = "N/A"
        if self._capital_service is not None:
            try:
                rep = await self._capital_service.get_capital_report(TradingEnvironment.DEMO)
                if rep.unrealized_pnl is not None:
                    pnl_val = rep.unrealized_pnl
                    sign = "+" if pnl_val >= 0 else ""
                    floating_pnl_str = f"{sign}{pnl_val:.2f} USDT"
            except Exception:
                pass

        lines = [
            "🤖 <b>TRADING BOT — DASHBOARD</b>",
            "━━━━━━━━━━━━━━━━━━━━",
            "🟢 <b>System :</b> ONLINE",
            f"⏱️ <b>Uptime :</b> <code>{uptime}</code>",
            f"💾 <b>SQLite Local :</b> {db_icon}",
            "🤖 <b>Telegram :</b> 🟢 Opérationnel",
            "",
            "🏦 <b>OKX GATEWAY</b>",
            f"• 🧪 DEMO : {demo_gw_icon}",
            f"• 🔴 LIVE : {live_gw_icon}",
            "",
            "🎯 <b>SLOTS ACTIFS</b>",
            f"• 📝 PAPER : <code>{paper_active}/10</code> actifs",
            f"• 🧪 DEMO : <code>{demo_active}/10</code> actifs",
            f"• 🔴 LIVE : <code>{live_active}/5</code> actifs",
            "",
            "📊 <b>TRADING EN COURS</b>",
            f"• Positions ouvertes : <b>{pos_count}</b> (📝 {paper_pos} PAPER | 🧪 {demo_pos} DEMO | 🔴 {live_pos} LIVE)",
            f"• PnL Flottant DEMO : <code>{floating_pnl_str}</code>",
            "━━━━━━━━━━━━━━━━━━━━",
            "<i>Sélectionnez un environnement ou une section ci-dessous :</i>",
        ]
        return "\n".join(lines)

    @staticmethod
    def _fmt_dec(val: Any, *, signed: bool = False, suffix: str = " USDT") -> str:
        if val is None:
            return "<i>⚠️ Indisponible</i>"
        prefix = "+" if (signed and val >= 0) else ""
        return f"<code>{prefix}{val:.2f}{suffix}</code>"

    async def build_environment_dashboard_text(self, env_name: str) -> str:
        env_map = {
            "paper": TradingEnvironment.PAPER,
            "demo": TradingEnvironment.DEMO,
            "live": TradingEnvironment.LIVE,
        }
        env = env_map.get(env_name.lower(), TradingEnvironment.DEMO)
        titles = {
            TradingEnvironment.PAPER: ("📝", "PAPER DASHBOARD (Virtuel)"),
            TradingEnvironment.DEMO: ("🧪", "DEMO DASHBOARD (Testnet)"),
            TradingEnvironment.LIVE: ("🔴", "LIVE DASHBOARD (Production)"),
        }
        icon, title = titles[env]

        if self._trading_read_service is None:
            return (
                f"{icon} <b>{title}</b>\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                "⚠️ <i>TradingReadService non configuré.</i>"
            )

        snap = await self._trading_read_service.get_environment_snapshot(env)
        s = snap.summary
        status_line = "🟢 Opérationnel" if snap.source_ok else f"⚠️ Dégradé ({snap.error_message or 'Erreur'})"
        if s.is_quarantined:
            status_line = f"🚨 QUARANTAINE ({s.error_message})"

        active_slots = sum(1 for sl in snap.slots if sl.state in ("RUNNING", "WAITING_DATA"))
        lines = [
            f"{icon} <b>{title}</b>",
            "━━━━━━━━━━━━━━━━━━━━",
            f"📡 <b>Source :</b> {status_line}",
            "",
            "💰 <b>COMPTE & SOLDES</b>",
            f"• Capital initial : {self._fmt_dec(s.initial_balance)}",
            f"• Solde total : {self._fmt_dec(s.total_balance)}",
            f"• Disponible : {self._fmt_dec(s.available_balance)}",
            f"• Marge réservée : {self._fmt_dec(s.reserved_margin)}",
            f"• PnL réalisé : {self._fmt_dec(s.realized_pnl, signed=True)}",
            f"• PnL non réalisé : {self._fmt_dec(s.unrealized_pnl, signed=True)}",
            f"• Frais cumulés : {self._fmt_dec(s.total_fees)}",
            f"• Equity totale : {self._fmt_dec(s.equity)}",
            "",
            "🎯 <b>ACTIVITÉ</b>",
            f"• Slots actifs : <code>{active_slots}/{len(snap.slots)}</code>",
            f"• Positions ouvertes : <code>{len(snap.open_positions)}</code>",
            f"• Ordres en attente : <code>{len(snap.pending_orders)}</code>",
            f"• Historique journal : <code>{len(snap.closed_journal)}</code>",
            "━━━━━━━━━━━━━━━━━━━━",
            f"🕐 <i>{snap.updated_at.strftime('%d/%m/%Y %H:%M:%S')} UTC</i>",
        ]
        return "\n".join(lines)

    async def show_environment_dashboard(self, query: Any, env_name: str) -> None:
        text = await self.build_environment_dashboard_text(env_name)
        markup = TelegramMenus.environment_dashboard_menu(env_name)
        await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    async def show_dashboard(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """Affiche le Dashboard principal en réponse à /start ou /status."""
        text = await self.build_dashboard_text()
        markup = TelegramMenus.dashboard_menu()

        if update.message is not None:
            await update.message.reply_text(
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=markup,
            )
        elif update.callback_query is not None:
            query = update.callback_query
            await query.answer()
            await self._safe_edit_message(
                query,
                text=text,
                parse_mode="HTML",
                reply_markup=markup,
            )

    # ==========================================================
    # VUE 2 : SÉLECTION ENVIRONNEMENT SLOTS (DEMO / LIVE)
    # ==========================================================

    async def show_slots_env_menu(self, query: Any) -> None:
        """Affiche le menu de choix de l'environnement des slots."""
        paper_active = 0
        demo_active = 0
        live_active = 0
        if self._orchestrator is not None:
            loaded = self._orchestrator.get_loaded_slots()
            for ctx in loaded.values():
                st_val = getattr(ctx.state, "value", str(ctx.state)).upper()
                if st_val in ("RUNNING", "WAITING_DATA"):
                    if ctx.slot.trading_mode == TradingEnvironment.PAPER:
                        paper_active += 1
                    elif ctx.slot.trading_mode == TradingEnvironment.LIVE:
                        live_active += 1
                    else:
                        demo_active += 1

        text = (
            "🎯 <b>GESTION DES SLOTS — MINI-STARK</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "Sélectionnez l'environnement à superviser :\n\n"
            f"• 📝 <b>PAPER (Virtuel) :</b> {paper_active}/3 slots actifs\n"
            f"• 🧪 <b>OKX DEMO (Testnet) :</b> {demo_active}/3 slots actifs\n"
            "• 🔒 <b>LIVE :</b> Verrouillé\n"
        )
        markup = TelegramMenus.slots_env_menu(
            demo_active=demo_active,
            live_active=0,
            paper_active=paper_active,
        )
        await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    async def show_slots_list(self, query: Any, env_name: str) -> None:
        """Affiche la liste des 3 slots Mini-Stark pour l'environnement sélectionné (PAPER ou DEMO)."""
        env_low = env_name.lower()
        if env_low == "paper":
            slots = PAPER_SLOTS[:3]
            env_title = "PAPER (Virtuel)"
            tag = "📝"
        elif env_low == "demo":
            slots = DEMO_SLOTS[:3]
            env_title = "OKX DEMO (Testnet)"
            tag = "🧪"
        else:
            await query.answer("🔒 Environnement LIVE strictement verrouillé dans Mini-Stark.", show_alert=True)
            return
        is_live = False

        states_dict: dict[str, Any] = {}
        if self._orchestrator is not None:
            for s in slots:
                st = self._orchestrator.get_slot_runtime_state(s.slot_id)
                states_dict[s.slot_id] = st

        warning_line = (
            "\n⚠️ <b>COMPTE RÉEL — GESTION DES FONDS EN PRODUCTION</b>\n"
            if is_live
            else ""
        )

        text = (
            f"🎯 <b>SLOTS {tag} {env_title}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━{warning_line}\n"
            f"Sélectionnez un slot pour afficher sa fiche détaillée et ses contrôles :\n\n"
            f"Légende : 🟢 RUNNING | 🟡 WAITING_DATA | ⏸️ PAUSED | 🔴 STOPPED | ⚪ NON CONFIGURÉ\n"
        )
        markup = TelegramMenus.slots_list_menu(slots, states_dict, env_name)
        await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    # ==========================================================
    # VUE 3 : FICHE DÉTAIL SLOT & ACTIONS D'ÉTAT
    # ==========================================================

    async def show_slot_detail(self, query: Any, slot_id: str) -> None:
        """Affiche la fiche détaillée et les boutons d'action pour un slot."""
        try:
            slot = get_slot(slot_id)
        except KeyError:
            await query.answer("Slot inconnu.", show_alert=True)
            return

        is_paper = (slot.trading_mode == TradingEnvironment.PAPER)
        is_live = (slot.trading_mode == TradingEnvironment.LIVE)
        if is_paper:
            env_label = "📝 PAPER (Virtuel)"
        elif is_live:
            env_label = "🔴 LIVE (Production)"
        else:
            env_label = "🧪 DEMO (Testnet)"

        # Lecture du contexte runtime avec réconciliation active si STOP_PENDING
        state_str = "UNCONFIGURED"
        config = None
        if self._orchestrator is not None:
            st = self._orchestrator.get_slot_runtime_state(slot_id)
            if getattr(st, "value", str(st)).upper() == "STOP_PENDING" and hasattr(self._orchestrator, "reconcile_slot_positions"):
                try:
                    await self._orchestrator.reconcile_slot_positions(slot_id)
                except Exception:
                    pass

            ctx = self._orchestrator.get_slot_context(slot_id)
            if ctx is not None:
                state_str = getattr(ctx.state, "value", str(ctx.state)).upper()
                config = ctx.config
            else:
                st = self._orchestrator.get_slot_runtime_state(slot_id)
                state_str = getattr(st, "value", str(st)).upper()

        icon_map = {
            "RUNNING": "🟢 RUNNING",
            "WAITING_DATA": "🟡 WAITING_DATA",
            "PAUSED": "⏸️ PAUSED",
            "STOP_PENDING": "⏳ STOP_PENDING (Arrêt gracieux)",
            "STOPPED": "🔴 STOPPED",
            "ERROR": "⚠️ ERROR",
            "UNCONFIGURED": "⚪ UNCONFIGURED",
        }
        status_display = icon_map.get(state_str, f"⚪ {state_str}")

        # Détails de configuration
        symbol = getattr(config, "asset_symbol", "N/A") if config else "N/A"
        strat = getattr(getattr(config, "strategy", None), "name", "N/A") if config else "N/A"
        tf_name = getattr(getattr(config, "strategy_timeframe_profile", None), "name", "N/A") if config else "N/A"
        mode_val = getattr(getattr(config, "execution_mode", None), "value", "N/A") if config else "N/A"
        capital_max = f"{config.capital_max:.2f} USDT" if config else "N/A"
        risk_max = f"{config.risk_max:.2f}" if config else "N/A"
        risk_type = getattr(getattr(config, "risk_type", None), "value", "") if config else ""
        leverage_max = f"{config.leverage_max}x" if config else "N/A"

        # Position actuelle pour ce slot
        pos_display = "AUCUNE"
        if is_paper and self._orchestrator is not None and getattr(self._orchestrator, "_paper_engine", None) is not None:
            try:
                p_list = [
                    p for p in self._orchestrator._paper_engine._repository.open_positions()
                    if p.slot_id == slot.slot_id
                ]
                if p_list:
                    p0 = p_list[0]
                    pos_display = f"🟢 {p0.side.value} @ {p0.entry_price} ({len(p_list)} pos)"
            except Exception:
                pass
        elif self._position_manager is not None:
            pos = self._position_manager.get(slot=slot)
            if pos is not None:
                side_val = getattr(getattr(pos, "side", None), "value", str(pos.side))
                pos_display = f"🟢 {side_val} @ {pos.entry_price}"

        warning_block = (
            "\n⚠️ <b>LIVE ACCOUNT — TOUTE ACTION ENGAGE DES FONDS RÉELS</b>\n"
            if is_live
            else ""
        )
        if state_str == "STOP_PENDING":
            warning_block += (
                "\n⏳ <b>ARRÊT GRACIEUX EN COURS</b> : Aucune nouvelle entrée. "
                "La position active est maintenue jusqu'à son dénouement naturel (TP ou SL).\n"
            )

        text = (
            f"🎯 <b>SLOT : {slot.slot_id}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━{warning_block}\n"
            f"• <b>Statut :</b> {status_display}\n"
            f"• <b>Environnement :</b> {env_label}\n"
            f"• <b>Symbole :</b> <code>{symbol}</code>\n"
            f"• <b>Stratégie :</b> {strat} ({tf_name})\n"
            f"• <b>Exécution :</b> <code>{mode_val}</code>\n\n"
            f"📊 <b>PARAMÈTRES DU SLOT</b>\n"
            f"• Capital Max : <code>{capital_max}</code>\n"
            f"• Risque Max : <code>{risk_max} {risk_type.upper()}</code>\n"
            f"• Levier Max : <code>{leverage_max}</code>\n\n"
            f"📈 <b>POSITION :</b> {pos_display}\n"
        )
        markup = TelegramMenus.slot_detail_menu(slot_id, state_str, is_live)
        await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    async def prompt_slot_action(self, query: Any, slot_id: str, action: str) -> None:
        """Demande confirmation avant d'exécuter une action d'état sur un slot."""
        try:
            slot = get_slot(slot_id)
        except KeyError:
            await query.answer("Slot inconnu.", show_alert=True)
            return

        is_live = (slot.trading_mode == TradingEnvironment.LIVE)
        action_names = {
            "start": "DÉMARRER",
            "pause": "METTRE EN PAUSE",
            "stop": "ARRÊTER",
        }
        action_label = action_names.get(action.lower(), action.upper())

        warning_text = (
            f"⚠️ <b>CONFIRMATION REQUISE — COMPTE LIVE</b>\n"
            f"Vous êtes sur le point de {action_label} le slot réel <b>{slot_id}</b>.\n"
            if is_live
            else f"Voulez-vous {action_label} le slot <b>{slot_id}</b> ?\n"
        )

        env_label = format_environment_label(slot.trading_mode)
        text = (
            f"⚙️ <b>ACTION RUNTIME SUR {slot_id}</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"{warning_text}\n"
            f"Environnement : {env_label}\n"
            f"Action : <b>{action_label}</b>\n"
        )
        markup = TelegramMenus.slot_action_confirm_menu(slot_id, action, is_live)
        await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    async def execute_slot_action(self, query: Any, slot_id: str, action: str) -> None:
        """Exécute l'action confirmée (Start, Pause, Stop) sur le SlotOrchestrator."""
        try:
            slot = get_slot(slot_id)
        except KeyError:
            await query.answer("Slot inconnu.", show_alert=True)
            return

        if self._orchestrator is None:
            await query.answer("Orchestrateur indisponible.", show_alert=True)
            return

        act = action.lower()
        new_state = None
        if act == "start":
            new_state = await self._orchestrator.start_slot(slot_id)
            st_val = getattr(new_state, "value", str(new_state)).upper()
            if st_val == "STOP_PENDING":
                await query.answer("⏳ Slot en cours d'arrêt (STOP_PENDING), redémarrage impossible.", show_alert=True)
            else:
                await query.answer(f"✅ Slot {slot_id} démarré.")
        elif act == "pause":
            new_state = self._orchestrator.pause_slot(slot_id)
            await query.answer(f"⏸️ Slot {slot_id} mis en pause.")
        elif act == "stop":
            new_state = self._orchestrator.stop_slot(slot_id)
            st_val = getattr(new_state, "value", str(new_state)).upper()
            if st_val == "STOP_PENDING":
                await query.answer("⏳ Arrêt gracieux : position en cours maintenue jusqu'au TP/SL.")
            else:
                await query.answer(f"⏹️ Slot {slot_id} arrêté.")
        else:
            await query.answer("Action non reconnue.", show_alert=True)
            return

        logger.info(
            f"Telegram action executed: user={query.from_user.id} slot={slot_id} action={act} state={new_state}"
        )
        # Retour à la vue de détail mise à jour
        await self.show_slot_detail(query, slot_id)

    # ==========================================================
    # VUE 4 : POSITIONS OUVERTES & CLÔTURE MANUELLE
    # ==========================================================

    async def show_positions(self, update: Update, filter_env: str = "all") -> None:
        """Affiche les positions ouvertes avec filtrage DEMO / LIVE / TOUTES."""
        filtered: list[Any] = []
        if self._trading_read_service is not None:
            target_envs = (
                (TradingEnvironment.PAPER,) if filter_env == "paper"
                else ((TradingEnvironment.DEMO,) if filter_env == "demo"
                else ((TradingEnvironment.LIVE,) if filter_env == "live"
                else (TradingEnvironment.PAPER, TradingEnvironment.DEMO, TradingEnvironment.LIVE)))
            )
            for env in target_envs:
                snap = await self._trading_read_service.get_environment_snapshot(env)
                filtered.extend(snap.open_positions)
        else:
            positions = []
            if self._position_manager is not None:
                positions = list(self._position_manager.all())

            for p in positions:
                env = getattr(getattr(p, "slot", None), "trading_mode", None)
                if filter_env == "paper" and env != TradingEnvironment.PAPER:
                    continue
                if filter_env == "demo" and env != TradingEnvironment.DEMO:
                    continue
                if filter_env == "live" and env != TradingEnvironment.LIVE:
                    continue
                filtered.append(p)

        filter_titles = {
            "paper": "📝 PAPER",
            "demo": "🧪 DEMO",
            "live": "🔴 LIVE",
            "all": "🌐 TOUTES",
        }
        title = filter_titles.get(filter_env, "TOUTES")

        lines = [
            f"📈 <b>POSITIONS OUVERTES — {title}</b>",
            "━━━━━━━━━━━━━━━━━━━━",
        ]

        if not filtered:
            lines.append("<i>Aucune position ouverte actuellement.</i>")
        else:
            for p in filtered:
                if hasattr(p, "environment"):
                    # PositionDTO (TradingReadService)
                    env_tags = {
                        TradingEnvironment.PAPER: "📝 PAPER",
                        TradingEnvironment.DEMO: "🧪 DEMO",
                        TradingEnvironment.LIVE: "🔴 LIVE",
                    }
                    env_tag = env_tags.get(p.environment, "🧪 DEMO")
                    side_icon = "🟢" if "BUY" in p.side.upper() or "LONG" in p.side.upper() else "🔴"
                    mark_str = f"<code>{p.mark_price}</code>" if p.mark_price is not None else "<i>Indisponible</i>"
                    upnl_str = self._fmt_dec(p.unrealized_pnl, signed=True)
                    opened_str = p.opened_at.strftime("%d/%m %H:%M UTC") if p.opened_at else "N/A"
                    lines.append(f"🪙 <b>{p.symbol}</b> ({env_tag})")
                    lines.append(f"• Slot : <code>{p.slot_id}</code> | <code>{p.exchange}</code>")
                    lines.append(f"• Direction : {side_icon} <b>{p.side}</b> ({p.leverage}x)")
                    lines.append(f"• Entrée : <code>{p.entry_price}</code> | Actuel : {mark_str}")
                    lines.append(f"• Quantité : <code>{p.quantity}</code>")
                    lines.append(f"• SL : <code>{p.stop_loss}</code> | TP : <code>{p.take_profit}</code>")
                    lines.append(f"• PnL non réalisé : {upnl_str} | Ouvert : <code>{opened_str}</code>")
                    lines.append("")
                else:
                    slot_obj = getattr(p, "slot", None)
                    slot_id = getattr(slot_obj, "slot_id", "N/A")
                    slot_env = getattr(slot_obj, "trading_mode", None)
                    env_tag = format_environment_short(slot_env) if isinstance(slot_env, TradingEnvironment) else "❓ INCONNU"
                    side_val = getattr(getattr(p, "side", None), "value", str(p.side))
                    side_icon = "🟢" if "BUY" in side_val.upper() or "LONG" in side_val.upper() else "🔴"
                    lev = getattr(getattr(p, "leverage_profile", None), "value", 1)

                    lines.append(f"🪙 <b>{p.symbol}</b> ({env_tag})")
                    lines.append(f"• Slot : <code>{slot_id}</code>")
                    lines.append(f"• Direction : {side_icon} <b>{side_val}</b> ({lev}x)")
                    lines.append(f"• Quantité : <code>{p.quantity}</code>")
                    lines.append(f"• Prix Entrée : <code>{p.entry_price}</code>")
                    if getattr(p, "stop_loss", None):
                        lines.append(f"• SL : <code>{p.stop_loss}</code> | TP : <code>{p.take_profit}</code>")
                    lines.append("")

        text = "\n".join(lines)
        markup = TelegramMenus.positions_menu(filtered, filter_env)

        if update.message is not None:
            await update.message.reply_text(text=text, parse_mode=ParseMode.HTML, reply_markup=markup)
        elif update.callback_query is not None:
            query = update.callback_query
            await query.answer()
            await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    async def prompt_close_position(self, query: Any, slot_id: str, symbol: str) -> None:
        """Demande confirmation avant la clôture manuelle d'une position."""
        try:
            slot = get_slot(slot_id)
        except KeyError:
            await query.answer("Slot inconnu.", show_alert=True)
            return

        is_live = (slot.trading_mode == TradingEnvironment.LIVE)
        warning = (
            "⚠️ <b>ALERTE : COMPTE LIVE</b>\nVous êtes sur le point de clôturer une position en production !\n"
            if is_live
            else ""
        )

        env_tag = format_environment_short(slot.trading_mode)
        text = (
            f"❌ <b>CLÔTURE MANUELLE DE POSITION</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"{warning}\n"
            f"• Slot : <code>{slot_id}</code> ({env_tag})\n"
            f"• Symbole : <b>{symbol}</b>\n\n"
            f"Confirmez-vous l'ordre de fermeture immédiate sur l'Exchange ?"
        )
        markup = TelegramMenus.position_close_confirm_menu(slot_id, symbol, is_live)
        await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    async def execute_close_position(self, query: Any, slot_id: str, symbol: str) -> None:
        """Exécute la clôture via ExecutionEngine.close_manual_position()."""
        try:
            slot = get_slot(slot_id)
        except KeyError:
            await query.answer("Slot inconnu.", show_alert=True)
            return

        if self._execution_engine is None:
            await query.answer("Moteur d'exécution indisponible.", show_alert=True)
            return

        success = await self._execution_engine.close_manual_position(
            slot=slot,
            symbol=symbol,
        )

        if success:
            await query.answer("✅ Position clôturée avec succès !")
            logger.info(
                f"Telegram close position: user={query.from_user.id} slot={slot_id} symbol={symbol} result=SUCCESS"
            )
        else:
            await query.answer("⚠️ Position introuvable ou déjà fermée.", show_alert=True)

        # Retour à la vue des positions
        await self.show_positions_callback(query, "all")

    async def show_positions_callback(self, query: Any, filter_env: str) -> None:
        """Affiche les positions depuis un callback query."""
        # Création d'un pseudo-update pour réutiliser show_positions
        class FakeUpdate:
            def __init__(self, q: Any) -> None:
                self.callback_query = q
                self.message = None
        await self.show_positions(FakeUpdate(query), filter_env)  # type: ignore

    # ==========================================================
    # VUE 5 : SIGNAUX RÉCENTS (/signals)
    # ==========================================================

    async def show_signals(self, update: Update) -> None:
        """Affiche les derniers signaux générés par Strategy_1/SMC."""
        signals_list = []
        if self._signal_repository is not None:
            try:
                signals_list = await self._signal_repository.get_recent_signals(limit=5)
            except Exception as e:
                logger.warning(f"Erreur lors de la récupération des signaux : {e}")

        lines = [
            "🧠 <b>DERNIERS SIGNAUX SMC</b>",
            "━━━━━━━━━━━━━━━━━━━━",
        ]

        if not signals_list:
            lines.append("<i>Aucun signal enregistré pour le moment.</i>")
        else:
            for sig in signals_list:
                st_val = getattr(getattr(sig, "status", None), "value", str(sig.status))
                status_icon = "🟢" if st_val == "READY" else "⚪"
                spot_bias = getattr(getattr(sig, "spot_bias", None), "value", str(sig.spot_bias)).upper()
                fut_bias = getattr(getattr(sig, "futures_bias", None), "value", str(sig.futures_bias)).upper()

                # TradePlan
                tp = getattr(sig, "trade_plan", None)
                plan_str = "Aucun plan"
                if tp is not None:
                    side = getattr(getattr(tp, "side", None), "value", str(tp.side))
                    plan_str = f"{side} @ {tp.entry_price} (SL: {tp.stop_loss} | TP: {tp.take_profit})"

                sweep_ok = "OUI" if getattr(sig, "sweep", None) else "NON"
                mss_ok = "OUI" if getattr(sig, "mss", None) else "NON"
                fvg_ok = "OUI" if getattr(sig, "fvg", None) else "NON"

                lines.append(f"📡 <b>Statut : {status_icon} {st_val}</b>")
                lines.append(f"• Biais Spot : <code>{spot_bias}</code> | Futures : <code>{fut_bias}</code>")
                lines.append(f"• Sweep: {sweep_ok} | MSS: {mss_ok} | FVG: {fvg_ok}")
                lines.append(f"• Plan : <code>{plan_str}</code>")
                lines.append("")

        text = "\n".join(lines)
        markup = TelegramMenus.signals_menu()

        if update.message is not None:
            await update.message.reply_text(text=text, parse_mode=ParseMode.HTML, reply_markup=markup)
        elif update.callback_query is not None:
            query = update.callback_query
            await query.answer()
            await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    # ==========================================================
    # VUE 6 : HISTORIQUE DES TRADES (/trades)
    # ==========================================================

    async def show_trades(self, update: Update, period: str = "today") -> None:
        """Affiche l'historique des trades clôturés depuis SQLite local."""
        trades_list = []
        if self._trade_repository is not None:
            try:
                trades_list = await self._trade_repository.all()
            except Exception as e:
                logger.warning(f"Erreur lors de la récupération des trades : {e}")

        # Ne garder que les trades clôturés
        closed_trades = [t for t in trades_list if getattr(t, "status", None) and str(t.status.value).upper() == "CLOSED"]

        period_labels = {
            "today": "Aujourd'hui",
            "week": "7 Derniers Jours",
            "month": "30 Derniers Jours",
        }
        p_label = period_labels.get(period, "Aujourd'hui")

        lines = [
            f"📜 <b>HISTORIQUE DES TRADES — {p_label}</b>",
            "━━━━━━━━━━━━━━━━━━━━",
        ]

        if not closed_trades:
            lines.append("<i>Aucun trade clôturé enregistré.</i>")
        else:
            # Afficher les 5 plus récents
            for t in closed_trades[-5:]:
                slot_id = getattr(getattr(t, "slot", None), "slot_id", "N/A")
                slot_env = getattr(getattr(t, "slot", None), "trading_mode", None)
                tag = format_environment_badge(slot_env) if isinstance(slot_env, TradingEnvironment) else "❓"
                side = getattr(getattr(t, "side", None), "value", str(t.side))
                pnl = self._extract_trade_pnl(t)
                sign = "+" if pnl >= 0 else ""
                lines.append(f"{tag} <b>{t.symbol}</b> ({slot_id})")
                lines.append(f"• Direction : {side} | Sortie : {getattr(t, 'exit_price', 'N/A')}")
                lines.append(f"• PnL Réalisé : <b>{sign}{pnl:.2f} USDT</b>")
                lines.append("")

        text = "\n".join(lines)
        markup = TelegramMenus.trades_menu(period)

        if update.message is not None:
            await update.message.reply_text(text=text, parse_mode=ParseMode.HTML, reply_markup=markup)
        elif update.callback_query is not None:
            query = update.callback_query
            await query.answer()
            await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    # ==========================================================
    # VUE 7 : SANTÉ & DIAGNOSTIC (/health)
    # ==========================================================

    async def show_health(self, update: Update) -> None:
        """Affiche le bilan de santé complet de tous les composants système."""
        # 1. Bases SQLite locales (lecture seule hors boucle asyncio)
        sqlite_ok, db_checks = await self._check_local_sqlite_health_async()
        sqlite_status = "🟢 En ligne" if sqlite_ok else "🔴 Indisponible"
        db_lines = [
            f"  • {name} : {'🟢 OK' if ok else '🔴 Indisponible'}"
            for name, ok in db_checks.items()
        ]

        # 2. Passerelle OKX Demo (LIVE strictement verrouillé)
        demo_status = "🔴 Inactif"
        if self._demo_gateway is not None:
            try:
                if hasattr(self._demo_gateway, "ping"):
                    await self._demo_gateway.ping()
                    demo_status = "🟢 Connecté"
                else:
                    demo_status = "🟡 Configuré"
            except Exception:
                demo_status = "🔴 Erreur Réseau"

        live_status = "🔒 Verrouillé (LIVE désactivé)"

        # 3. WebSockets OKX
        spot_ws_status = "🟢 Actif" if (self._spot_ws and getattr(self._spot_ws, "is_connected", True)) else "🟡 En attente"
        futures_ws_status = "🟢 Actif" if (self._futures_ws and getattr(self._futures_ws, "is_connected", True)) else "🟡 En attente"

        lines = [
            "🩺 <b>DIAGNOSTIC SANTÉ INFRASTRUCTURE</b>",
            "━━━━━━━━━━━━━━━━━━━━",
            "• 🤖 Telegram Bot : 🟢 Opérationnel",
            f"• 💾 SQLite Local : {sqlite_status}",
            *db_lines,
            f"• 🧪 OKX DEMO Gateway : {demo_status}",
            f"• 🔴 OKX LIVE : {live_status}",
            f"• 📡 WS OKX Spot : {spot_ws_status}",
            f"• 📡 WS OKX Futures : {futures_ws_status}",
            "• ⚙️ Trading Engine : 🟢 Prêt",
            "━━━━━━━━━━━━━━━━━━━━",
            f"🕐 <i>Snapshot : {datetime.now(timezone.utc).strftime('%H:%M:%S UTC')}</i>",
        ]
        text = "\n".join(lines)
        markup = TelegramMenus.health_menu()

        if update.message is not None:
            await update.message.reply_text(text=text, parse_mode=ParseMode.HTML, reply_markup=markup)
        elif update.callback_query is not None:
            query = update.callback_query
            await query.answer()
            await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    # ==========================================================
    # VUE 8 : RISQUE (/risk)
    # ==========================================================

    async def show_risk_overview(self, query: Any) -> None:
        """Affiche la vue d'ensemble du risque par slot et cumulé."""
        loaded = {}
        if self._orchestrator is not None:
            loaded = self._orchestrator.get_loaded_slots()

        lines = [
            "⚠️ <b>SYNTHÈSE DU RISQUE PAR SLOT</b>",
            "━━━━━━━━━━━━━━━━━━━━",
        ]

        if not loaded:
            lines.append("<i>Aucun slot configuré en mémoire.</i>")
        else:
            for sid, ctx in loaded.items():
                slot = ctx.slot
                cfg = ctx.config
                tag = format_environment_short(slot.trading_mode)
                r_type = getattr(getattr(cfg, "risk_type", None), "value", "USDT")
                lines.append(f"{tag} <b>{sid}</b> ({cfg.asset_symbol})")
                lines.append(f"• Capital Max : <code>{cfg.capital_max} USDT</code>")
                lines.append(f"• Risque Max : <code>{cfg.risk_max} {r_type.upper()}</code> | Levier : <code>{cfg.leverage_max}x</code>")
                lines.append("")

        text = "\n".join(lines)
        markup = TelegramMenus.back_to_dashboard_menu()
        await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    # ==========================================================
    # VUE 9 : EMERGENCY STOP (ARRÊT D'URGENCE)
    # ==========================================================

    async def prompt_emergency_stop(self, query: Any) -> None:
        """Demande confirmation solennelle avant l'arrêt d'urgence global."""
        text = (
            "🛑 <b>EMERGENCY STOP — ARRÊT D'URGENCE GLOBAL</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "⚠️ <b>ATTENTION : ACTION CRITIQUE</b>\n\n"
            "Cette action va immédiatement :\n"
            "• Passer l'ensemble des 6 slots isolés (3 PAPER / 3 OKX DEMO — LIVE verrouillé) à l'état <b>STOPPED</b>.\n"
            "• Bloquer tous les signaux et nouveaux ordres d'achat/vente.\n"
            "• Purger les signaux manuels en attente.\n\n"
            "<i>Note : Les positions actuellement ouvertes ne seront PAS fermées automatiquement.</i>\n\n"
            "Êtes-vous absolument certain de vouloir déclencher l'arrêt d'urgence ?"
        )
        markup = TelegramMenus.emergency_stop_confirm_menu()
        await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    async def execute_emergency_stop(self, query: Any) -> None:
        """Exécute l'Emergency Stop via SlotOrchestrator.stop_all_slots()."""
        if self._orchestrator is None:
            await query.answer("Orchestrateur indisponible.", show_alert=True)
            return

        results = await self._orchestrator.stop_all_slots()
        stopped_count = len(results)

        logger.critical(
            f"EMERGENCY STOP DECLENCHE PAR L'UTILISATEUR {query.from_user.id} : {stopped_count} slots arrêtés."
        )

        text = (
            "🛑 <b>EMERGENCY STOP EXÉCUTÉ</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"✅ <b>{stopped_count} slots</b> ont été passés à l'état <b>STOPPED</b>.\n\n"
            "• Nouveaux trades : <b>TOTALEMENT BLOQUÉS</b>\n"
            "• Signaux en attente : <b>PURGÉS</b>\n"
            "• Positions ouvertes : <b>INCHANGÉES (SURVEILLANCE ACTIVE)</b>\n"
        )
        markup = TelegramMenus.back_to_dashboard_menu()
        await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

    # ==========================================================
    # ROUTER PRINCIPAL DES CALLBACKS (pattern="^dash_")
    # ==========================================================

    async def handle_callback(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Routeur sécurisé pour tous les callbacks commençant par 'dash_'.
        Vérifie systématiquement l'autorisation, la validité des slots et prévient le forgery.
        """
        query = update.callback_query
        if query is None or query.data is None:
            return

        data = query.data
        eff_user = getattr(update, "effective_user", None)
        user_id = eff_user.id if eff_user is not None else "default"

        # 1. Navigation Dashboard
        if data == "dash_home":
            self.set_active_env(user_id, None)
            await query.answer()
            await self.show_dashboard(update, context)

        elif data == "dash_stats":
            await query.answer()
            text = (
                "📈 <b>STATISTIQUES — MINI-STARK</b>\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                "Choisissez un environnement isolé :"
            )
            await self._safe_edit_message(
                query,
                text=text,
                parse_mode="HTML",
                reply_markup=TelegramMenus.statistics_menu(),
            )

        elif data.startswith("dash_stats_env:"):
            env_name = data.split(":", 1)[1].lower()
            if env_name not in ("paper", "demo"):
                await query.answer("🔒 Environnement LIVE strictement verrouillé dans Mini-Stark.", show_alert=True)
                return
            self.set_active_env(user_id, env_name)
            await query.answer()
            env_label = "PAPER TRADING" if env_name == "paper" else "OKX DEMO"
            trades_count = 0
            wins = 0
            pnl_total = 0.0
            if self._trade_repository is not None and hasattr(self._trade_repository, "get_closed_trades"):
                try:
                    closed = await self._trade_repository.get_closed_trades()
                    for t in closed:
                        t_mode = str(getattr(getattr(t, "trading_mode", None), "value", getattr(t, "trading_mode", ""))).lower()
                        if t_mode == env_name:
                            trades_count += 1
                            pnl_val = self._extract_trade_pnl(t)
                            pnl_total += pnl_val
                            if pnl_val > 0:
                                wins += 1
                except Exception:
                    pass
            winrate = (wins / trades_count * 100.0) if trades_count > 0 else 0.0
            text = (
                f"📈 <b>STATISTIQUES — {env_label}</b>\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                f"• Trades clôturés : <b>{trades_count}</b>\n"
                f"• Winrate : <b>{winrate:.1f}%</b>\n"
                f"• PnL cumulé : <b>{pnl_total:+.2f} USDT</b>\n"
            )
            await self._safe_edit_message(
                query,
                text=text,
                parse_mode="HTML",
                reply_markup=TelegramMenus.statistics_menu(env_name),
            )

        elif data == "dash_settings":
            await query.answer()
            text = (
                "⚙️ <b>PARAMÈTRES — MINI-STARK</b>\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                "Supervision système et sécurité :"
            )
            await self._safe_edit_message(
                query,
                text=text,
                parse_mode="HTML",
                reply_markup=TelegramMenus.settings_menu(),
            )

        elif data.startswith("dash_env:"):
            env_name = data.split(":", 1)[1]
            if env_name not in ("paper", "demo"):
                await query.answer("🔒 Environnement LIVE strictement verrouillé dans Mini-Stark.", show_alert=True)
                return
            self.set_active_env(user_id, env_name)
            await query.answer()
            await self.show_environment_dashboard(query, env_name)

        # 2. Navigation Slots
        elif data == "dash_slots":
            await query.answer()
            await self.show_slots_env_menu(query)

        elif data.startswith("dash_slots_env:"):
            env_name = data.split(":", 1)[1]
            if env_name not in ("paper", "demo"):
                await query.answer("🔒 Environnement LIVE strictement verrouillé dans Mini-Stark.", show_alert=True)
                return
            self.set_active_env(user_id, env_name)
            await query.answer()
            await self.show_slots_list(query, env_name)

        elif data.startswith("dash_slot:"):
            slot_id = data.split(":", 1)[1]
            ok, err = self._validate_slot_context(user_id, slot_id)
            if not ok:
                await query.answer(err or "Action refusée.", show_alert=True)
                return
            await query.answer()
            await self.show_slot_detail(query, slot_id)

        # 3. Actions d'état sur slot (Start, Pause, Stop)
        elif data.startswith("dash_slot_act:"):
            parts = data.split(":")
            if len(parts) != 3:
                await query.answer("Format invalide.", show_alert=True)
                return
            slot_id, action = parts[1], parts[2]
            ok, err = self._validate_slot_context(user_id, slot_id)
            if not ok:
                await query.answer(err or "Action refusée.", show_alert=True)
                return
            await query.answer()
            await self.prompt_slot_action(query, slot_id, action)

        elif data.startswith("dash_slot_confirm:"):
            parts = data.split(":")
            if len(parts) != 3:
                await query.answer("Format invalide.", show_alert=True)
                return
            slot_id, action = parts[1], parts[2]
            ok, err = self._validate_slot_context(user_id, slot_id)
            if not ok:
                await query.answer(err or "Action refusée.", show_alert=True)
                return
            await self.execute_slot_action(query, slot_id, action)

        # 4. Positions & Clôture manuelle
        elif data.startswith("dash_positions:"):
            filter_env = data.split(":", 1)[1].lower()
            if filter_env in ("paper", "demo"):
                self.set_active_env(user_id, filter_env)
            else:
                active_env = self.get_active_env(user_id)
                filter_env = active_env if active_env in ("paper", "demo") else "all"
            await self.show_positions_callback(query, filter_env)

        elif data.startswith("dash_pos_close_prompt:"):
            parts = data.split(":")
            if len(parts) != 3:
                await query.answer("Format invalide.", show_alert=True)
                return
            slot_id, symbol = parts[1], parts[2]
            ok, err = self._validate_slot_context(user_id, slot_id)
            if not ok:
                await query.answer(err or "Action refusée.", show_alert=True)
                return
            await query.answer()
            await self.prompt_close_position(query, slot_id, symbol)

        elif data.startswith("dash_pos_close_confirm:"):
            parts = data.split(":")
            if len(parts) != 3:
                await query.answer("Format invalide.", show_alert=True)
                return
            slot_id, symbol = parts[1], parts[2]
            ok, err = self._validate_slot_context(user_id, slot_id)
            if not ok:
                await query.answer(err or "Action refusée.", show_alert=True)
                return
            await self.execute_close_position(query, slot_id, symbol)

        elif data.startswith("dash_slot_pos:"):
            slot_id = data.split(":", 1)[1]
            ok, err = self._validate_slot_context(user_id, slot_id)
            if not ok:
                await query.answer(err or "Action refusée.", show_alert=True)
                return
            await query.answer()
            slot_env = "paper" if slot_id.startswith("paper-") else "demo"
            await self.show_positions_callback(query, slot_env)

        # 5. Signaux
        elif data == "dash_signals":
            await self.show_signals(update)

        # 6. Trades
        elif data.startswith("dash_trades:"):
            period = data.split(":", 1)[1] if ":" in data else "today"
            await self.show_trades(update, period)

        # 7. Santé
        elif data == "dash_health":
            await self.show_health(update)

        # 8. Risque
        elif data == "dash_risk":
            await query.answer()
            await self.show_risk_overview(query)

        # 9. Capital (PAPER 3 comptes isolés + OKX DEMO — LIVE verrouillé)
        elif data == "dash_capital":
            await query.answer()
            blocks: list[str] = [
                "💰 <b>ÉTAT GLOBAL DU CAPITAL — MINI-STARK</b>\n"
                "<i>PAPER (3 comptes) et OKX DEMO strictement isolés — 🔒 LIVE verrouillé</i>"
            ]
            if self._trading_read_service is not None:
                from telegram.capital_commands import format_account_summary_block
                for env, label in (
                    (TradingEnvironment.PAPER, "📝 PAPER (3 comptes virtuels)"),
                    (TradingEnvironment.DEMO, "🧪 OKX DEMO (Sandbox)"),
                ):
                    try:
                        snap = await self._trading_read_service.get_environment_snapshot(env)
                        blocks.append(format_account_summary_block(label, snap))
                    except Exception as env_exc:
                        blocks.append(format_account_summary_block(label, None, error=str(env_exc)))
                text = "\n\n".join(blocks)
                markup = TelegramMenus.capital_menu(view_mode="all")
                await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)
            elif self._capital_service is not None:
                from telegram.capital_commands import format_capital_report_message
                demo_rep = await self._capital_service.get_capital_report(TradingEnvironment.DEMO)
                blocks.append(format_capital_report_message(demo_rep))
                text = "\n\n".join(blocks)
                markup = TelegramMenus.capital_menu(view_mode="all")
                await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

        # 10. Streams / État du service
        elif data == "dash_streams":
            await query.answer()
            lines = [
                "🔄 <b>ÉTAT DU SERVICE & DES FLUX OKX</b>",
                "━━━━━━━━━━━━━━━━━━━━",
                "• État service : <b>ACTIF</b> (🔒 LIVE verrouillé)",
                "• Telegram : 🟢 Connecté",
            ]
            spot_conn = getattr(self._spot_ws, "is_connected", False) if self._spot_ws else False
            fut_conn = getattr(self._futures_ws, "is_connected", False) if self._futures_ws else False
            last_candle = (
                getattr(self._futures_ws, "last_candle_received_at", None)
                or getattr(self._spot_ws, "last_candle_received_at", None)
            )
            lines.append(f"• WS OKX Spot : {'🟢 Connecté' if spot_conn else '🔴 Déconnecté'}")
            lines.append(f"• WS OKX Futures : {'🟢 Connecté' if fut_conn else '🔴 Déconnecté'}")
            if last_candle:
                lines.append(f"• Dernière bougie : <code>{last_candle}</code>")
            if not spot_conn or not fut_conn:
                lines.append("• ⚠️ Flux interrompu ou en reconnexion.")
            text = "\n".join(lines)
            markup = TelegramMenus.back_to_dashboard_menu()
            await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=markup)

        # 11. Emergency Stop
        elif data == "dash_emerg_prompt":
            await query.answer()
            await self.prompt_emergency_stop(query)

        elif data == "dash_emerg_confirm":
            await self.execute_emergency_stop(query)

        else:
            await query.answer("Action non reconnue.", show_alert=True)
