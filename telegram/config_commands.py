from __future__ import annotations

import asyncio
import math
from typing import Any

from telegram import Update
from telegram.error import (
    BadRequest,
    NetworkError,
    TimedOut,
)
from telegram.ext import ContextTypes

from config.assets import get_asset
from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.settings import (
    SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS,
    SLOT_CONFIG_SQLITE_PATH,
)
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile
from config.trading_mode import TradingEnvironment
from core.models.slot import Slot
from core.models.slot_config import SlotConfig
from core.slot_registry import ALL_SLOTS, get_slot
from storage.sqlite_slot_configs import SqliteSlotConfigRepository
from telegram.auth import is_authorized
from telegram.env_labels import format_environment_label
from telegram.menus import TelegramMenus

import logging
logger = logging.getLogger(__name__)


class ConfigCommands:
    """
    Gestionnaire interactif de la configuration des slots via Telegram.
    """

    def __init__(
        self,
        *,
        orchestrator: Any | None = None,
        spot_ws: Any | None = None,
        futures_ws: Any | None = None,
        repository: Any | None = None,
        trade_repository: Any | None = None,
    ) -> None:
        self._repository = (
            repository
            if repository is not None
            else SqliteSlotConfigRepository(
                sqlite_path=SLOT_CONFIG_SQLITE_PATH,
                busy_timeout_ms=SLOT_CONFIG_SQLITE_BUSY_TIMEOUT_MS,
            )
        )
        if trade_repository is not None:
            self._trade_repository = trade_repository
        else:
            try:
                from storage.trades import TradeRepository
                self._trade_repository = TradeRepository()
            except Exception:
                self._trade_repository = None
        self._orchestrator = orchestrator
        self._spot_ws = spot_ws
        self._futures_ws = futures_ws
        self._registry = None
        self._worker = None
        # Stockage temporaire des brouillons en mémoire : key = f"{user_id}:{slot_id}"
        self._drafts: dict[str, SlotConfig] = {}
        # Suivi des saisies texte personnalisées en attente : key = str(user_id) -> {"slot_id": slot_id, "field": field}
        self._pending_input: dict[str, dict[str, str]] = {}
        # Verrous par slot pour sérialiser les mutations concurrentes de brouillon sans bloquer les autres slots
        self._slot_locks: dict[str, asyncio.Lock] = {}
        # Verrous et tâches de synchronisation arrière-plan (OKX WS/REST + worker)
        self._sync_locks: dict[str, asyncio.Lock] = {}
        self._sync_tasks: set[asyncio.Task[Any]] = set()
        # Contexte d'environnement actif partagé avec DashboardManager ('paper' ou 'demo')
        self._local_active_env: dict[str, str] = {}
        self._env_getter: Any | None = None
        self._env_setter: Any | None = None

    def bind_env_context(self, *, getter: Any, setter: Any) -> None:
        self._env_getter = getter
        self._env_setter = setter

    def _get_active_env(self, user_id: int | str) -> str | None:
        if callable(self._env_getter):
            return self._env_getter(user_id)
        return self._local_active_env.get(str(user_id))

    def _set_active_env(self, user_id: int | str, env_code: str | None) -> None:
        if callable(self._env_setter):
            self._env_setter(user_id, env_code)
            return
        key = str(user_id)
        if env_code in ("paper", "demo"):
            self._local_active_env[key] = env_code
        else:
            self._local_active_env.pop(key, None)

    def _validate_slot_env_context(self, user_id: int | str, slot_id: str) -> tuple[bool, str | None]:
        if slot_id.startswith("paper-"):
            slot_env = "paper"
        elif slot_id.startswith("demo-"):
            slot_env = "demo"
        else:
            return False, "🔒 Environnement LIVE strictement verrouillé dans Mini-Stark."
        active_env = self._get_active_env(user_id)
        if active_env in ("paper", "demo") and active_env != slot_env:
            return (
                False,
                f"🔒 Slot {slot_id} inaccessible depuis le contexte {active_env.upper()}.",
            )
        return True, None

    def _get_slot_lock(self, slot_id: str) -> asyncio.Lock:
        lock = self._slot_locks.get(slot_id)
        if lock is None:
            lock = asyncio.Lock()
            self._slot_locks[slot_id] = lock
        return lock

    def _get_sync_lock(self, slot_id: str) -> asyncio.Lock:
        lock = self._sync_locks.get(slot_id)
        if lock is None:
            lock = asyncio.Lock()
            self._sync_locks[slot_id] = lock
        return lock

    async def wait_for_background_syncs(self, timeout: float = 10.0) -> None:
        """Attend la fin des tâches de synchronisation arrière-plan (shutdown/tests)."""
        if not self._sync_tasks:
            return
        tasks = list(self._sync_tasks)
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=timeout)

    async def _background_sync_slot(
        self,
        *,
        slot: Slot,
        reloaded: SlotConfig,
        query: Any,
        paper_notice: str,
        executed_count: int,
    ) -> None:
        """Synchronise registre, WebSockets OKX et MarketStrategyWorker hors du chemin critique Telegram."""
        slot_id = slot.slot_id
        sync_errors: list[str] = []
        async with self._get_sync_lock(slot_id):
            if self._registry is not None:
                try:
                    self._registry.update_slot(slot, reloaded)
                    if self._spot_ws is not None and self._spot_ws.is_connected:
                        await self._spot_ws.sync_subscriptions()
                    if self._futures_ws is not None and self._futures_ws.is_connected:
                        await self._futures_ws.sync_subscriptions()
                except Exception as reg_err:
                    sync_errors.append(f"flux OKX: {reg_err}")
                    logger.warning(
                        f"Telegram cfg_save (bg) : impossible d'actualiser le registre de flux pour {slot_id} ({reg_err})"
                    )

            if self._worker is not None:
                try:
                    await self._worker.reconfigure_slot(slot, reloaded)
                except Exception as worker_err:
                    sync_errors.append(f"worker: {worker_err}")
                    logger.warning(
                        f"Telegram cfg_save (bg) : impossible de reconfigurer le worker pour {slot_id} ({worker_err})"
                    )

        if sync_errors:
            status_header = (
                "⚠️ <b>CONFIGURATION ENREGISTRÉE — SYNCHRONISATION PARTIELLE</b>\n"
                f"<i>Erreur(s) : {'; '.join(sync_errors)}</i>\n"
            )
        else:
            status_header = (
                "✅ <b>CONFIGURATION ENREGISTRÉE ET SYNCHRONISÉE !</b>\n"
            )
        try:
            await self._safe_edit_message(
                query,
                text=(
                    status_header
                    + paper_notice
                    + "\n"
                    + self._format_slot_display(
                        slot=slot,
                        config=reloaded,
                        is_draft=False,
                        executed_count=executed_count,
                    )
                ),
                parse_mode="HTML",
                reply_markup=TelegramMenus.slot_details_menu(slot_id),
            )
        except Exception as edit_err:
            logger.debug(
                f"Telegram cfg_save (bg) : mise à jour finale du message ignorée pour {slot_id} ({edit_err})"
            )

    @staticmethod
    def _clone_config(current_config: SlotConfig, **overrides: Any) -> SlotConfig:
        """Clone un SlotConfig en préservant systématiquement TOUS les champs existants, y compris timeframe_roles."""
        params: dict[str, Any] = dict(
            asset_symbol=current_config.asset_symbol,
            strategy=current_config.strategy,
            strategy_timeframe_profile=current_config.strategy_timeframe_profile,
            timeframe_roles=current_config.timeframe_roles,
            execution_mode=current_config.execution_mode,
            capital_max=current_config.capital_max,
            risk_type=current_config.risk_type,
            risk_max=current_config.risk_max,
            leverage_max=current_config.leverage_max,
            max_positions=current_config.max_positions,
            max_trades=current_config.max_trades,
            dynamic_stop_loss_enabled=current_config.dynamic_stop_loss_enabled,
            dynamic_take_profit_enabled=current_config.dynamic_take_profit_enabled,
            stop_loss_monitor_timeframe=current_config.stop_loss_monitor_timeframe,
            take_profit_monitor_timeframe=current_config.take_profit_monitor_timeframe,
            tp_sl_mode=current_config.tp_sl_mode,
            break_even_enabled=current_config.break_even_enabled,
            trailing_stop_enabled=current_config.trailing_stop_enabled,
            paper_initial_capital=current_config.paper_initial_capital,
        )
        if "strategy_timeframe_profile" in overrides and "timeframe_roles" not in overrides:
            params["timeframe_roles"] = None
        if "timeframe_roles" in overrides and "strategy_timeframe_profile" not in overrides:
            params["strategy_timeframe_profile"] = None
        params.update(overrides)
        return SlotConfig(**params)

    def set_repository(self, repository: Any) -> None:
        """Associe le repository SQLite local de configuration des slots."""
        if repository is not None:
            self._repository = repository

    def set_orchestrator(self, orchestrator: Any) -> None:
        """Associe le SlotOrchestrator pour recharger les configurations à chaud."""
        self._orchestrator = orchestrator
        repo = getattr(orchestrator, "_slot_config_repo", None) if orchestrator is not None else None
        if repo is not None:
            self._repository = repo
        trade_repo = getattr(orchestrator, "_trade_repo", None) if orchestrator is not None else None
        if trade_repo is not None:
            self._trade_repository = trade_repo

    async def _count_executed_trades_for_slot(self, slot: Slot) -> int:
        if slot.trading_mode == TradingEnvironment.PAPER:
            paper_engine = getattr(self._orchestrator, "_paper_engine", None) if self._orchestrator is not None else None
            if paper_engine is not None:
                return int(paper_engine.count_executed_trades_for_slot(slot.slot_id))
            return 0
        if self._trade_repository is not None:
            try:
                return int(await self._trade_repository.count_executed_trades_for_slot(slot=slot))
            except Exception:
                return 0
        return 0

    def set_worker(self, worker: Any) -> None:
        """Associe le MarketStrategyWorker pour reconfigurer les slots à chaud."""
        self._worker = worker

    def set_websockets(
        self,
        *,
        spot_ws: Any | None = None,
        futures_ws: Any | None = None,
        registry: Any | None = None,
    ) -> None:
        """Associe les clients WebSocket Spot et Futures ainsi que le registre pour l'observabilité."""
        if spot_ws is not None:
            self._spot_ws = spot_ws
        if futures_ws is not None:
            self._futures_ws = futures_ws
        if registry is not None:
            self._registry = registry

    def _get_draft_key(self, user_id: int | str, slot_id: str) -> str:
        return f"{user_id}:{slot_id}"

    def is_waiting_input(self, user_id: int | str) -> bool:
        """Vérifie si une saisie texte personnalisée est en attente pour cet utilisateur."""
        return str(user_id) in self._pending_input

    def cancel_waiting_input(self, user_id: int | str) -> None:
        """Annule toute attente de saisie texte personnalisée pour cet utilisateur."""
        self._pending_input.pop(str(user_id), None)

    async def _safe_edit_message(
        self,
        query: Any,
        *,
        text: str,
        parse_mode: str = "HTML",
        reply_markup: Any = None,
    ) -> None:
        """Modifie le message Telegram avec gestion robuste des timeouts et de 'Message is not modified'."""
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

    async def _get_or_init_slot_config(self, slot: Slot) -> SlotConfig:
        """Récupère la configuration existante ou la provisionne avec les valeurs initiales."""
        config = await self._repository.get(slot=slot)
        if config is None:
            config = await self._repository.get_or_create_default(
                slot=slot,
                asset_symbol="BTCUSDT",
                strategy=get_strategy("strategy_1"),
                strategy_timeframe_profile=get_profile(1),
                execution_mode=TradingMode.AUTO,
                capital_max=100.0,
                risk_type=RiskType.FIXED,
                risk_max=10.0,
                leverage_max=5,
            )
        return config

    @staticmethod
    def _get_state_icon(state: Any) -> str:
        """Retourne l'émoticône correspondant à l'état runtime du slot."""
        st_val = getattr(state, "value", str(state)).upper() if state is not None else ""
        if st_val == "WAITING_DATA":
            return "🟡"
        elif st_val == "RUNNING":
            return "🟢"
        elif st_val == "STOPPED":
            return "🔴"
        elif st_val == "PAUSED":
            return "⏸️"
        elif st_val == "ERROR":
            return "❌"
        elif st_val == "QUOTA_REACHED":
            return "⛔"
        elif st_val == "LOADING":
            return "🔄"
        elif st_val == "CONFIGURED":
            return "⚪"
        else:
            return "⚪"

    def _format_stream_status_label(
        self,
        ws: Any | None,
        stream_name: str,
        enabled: bool = True,
    ) -> str:
        """
        Formate l'état opérationnel d'un flux marché selon les 4 états explicites :
        - 🟢 Actif — dernière clôture reçue : HH:MM
        - 🟡 Connecté — attente prochaine clôture
        - 🔴 Déconnecté / erreur
        - ⚪ Désactivé
        """
        if not enabled:
            return "⚪ Désactivé"

        if ws is None:
            return "🔴 Déconnecté / erreur"

        try:
            if not getattr(ws, "is_connected", False):
                return "🔴 Déconnecté / erreur"

            st, last_at = ws.get_stream_status(stream_name)
            if st == "OK" and last_at:
                return f"🟢 Actif — dernière clôture reçue : {last_at}"
            elif st == "PENDING" or getattr(ws, "is_connected", False):
                return "🟡 Connecté — attente prochaine clôture"
            else:
                return "🔴 Déconnecté / erreur"
        except Exception:
            return "🔴 Déconnecté / erreur"

    @staticmethod
    def _resolve_slot_htf_ltf(config: SlotConfig) -> tuple[str, str, str]:
        """Résout (htf, ltf, profile_label) même lorsque strategy_timeframe_profile est None."""
        profile = getattr(config, "strategy_timeframe_profile", None)
        if profile is not None:
            return str(profile.htf).lower(), str(profile.ltf).lower(), str(profile.name)
        roles = getattr(config, "timeframe_roles", None)
        if roles is not None:
            htf = str(roles.get("context") or "1d").lower()
            ltf = str(roles.get("entry") or roles.get("structure") or "1h").lower()
            return htf, ltf, "Personnalisé"
        return "1d", "1h", "—"

    def _format_slot_streams_block(self, config: SlotConfig) -> str:
        """
        Formate la section textuelle '📡 FLUX MARCHÉ' pour un slot donné
        en résolvant à la demande l'état réel des flux nécessaires sur les WebSockets.
        """
        symbol = config.asset_symbol.upper()
        htf_raw, ltf_raw, _ = self._resolve_slot_htf_ltf(config)
        htf_str = htf_raw.upper()
        ltf_str = ltf_raw.upper()

        spot_htf_stream = f"{symbol.lower()}@kline_{htf_raw}"
        futures_htf_stream = f"{symbol.lower()}@kline_{htf_raw}"
        futures_ltf_stream = f"{symbol.lower()}@kline_{ltf_raw}"

        # 1. Spot HTF
        spot_htf_status = self._format_stream_status_label(self._spot_ws, spot_htf_stream)
        spot_htf_line = f"• <b>Spot HTF ({htf_str}) :</b> {spot_htf_status}"

        # 2. Futures HTF
        futures_htf_status = self._format_stream_status_label(self._futures_ws, futures_htf_stream)
        futures_htf_line = f"• <b>Futures HTF ({htf_str}) :</b> {futures_htf_status}"

        # 3. Futures LTF
        futures_ltf_status = self._format_stream_status_label(self._futures_ws, futures_ltf_stream)
        futures_ltf_line = f"• <b>Futures LTF ({ltf_str}) :</b> {futures_ltf_status}"

        # 4. SL Monitor (Futures)
        if not config.dynamic_stop_loss_enabled or not config.stop_loss_monitor_timeframe:
            sl_mon_line = f"• <b>SL Monitor (—) :</b> {self._format_stream_status_label(None, '', enabled=False)}"
        else:
            sl_tf_str = config.stop_loss_monitor_timeframe.upper()
            sl_stream = f"{symbol.lower()}@kline_{config.stop_loss_monitor_timeframe.lower()}"
            sl_status = self._format_stream_status_label(self._futures_ws, sl_stream)
            sl_mon_line = f"• <b>SL Monitor ({sl_tf_str}) :</b> {sl_status}"

        # 5. TP Monitor (Futures)
        if not config.dynamic_take_profit_enabled or not config.take_profit_monitor_timeframe:
            tp_mon_line = f"• <b>TP Monitor (—) :</b> {self._format_stream_status_label(None, '', enabled=False)}"
        else:
            tp_tf_str = config.take_profit_monitor_timeframe.upper()
            tp_stream = f"{symbol.lower()}@kline_{config.take_profit_monitor_timeframe.lower()}"
            tp_status = self._format_stream_status_label(self._futures_ws, tp_stream)
            tp_mon_line = f"• <b>TP Monitor ({tp_tf_str}) :</b> {tp_status}"

        return (
            "📡 <b>FLUX MARCHÉ</b>\n"
            f"{spot_htf_line}\n"
            f"{futures_htf_line}\n"
            f"{futures_ltf_line}\n"
            f"{sl_mon_line}\n"
            f"{tp_mon_line}\n\n"
        )

    def _format_slot_display(
        self,
        *,
        slot: Slot,
        config: SlotConfig,
        is_draft: bool = False,
        error_msg: str | None = None,
        executed_count: int = 0,
    ) -> str:
        """Formate la présentation textuelle complète d'un slot."""
        is_live = slot.trading_mode == TradingEnvironment.LIVE
        env_label = format_environment_label(slot.trading_mode)
        status_header = "📝 <b>MODIFICATION EN COURS (Brouillon non sauvegardé)</b>\n" if is_draft else ""
        live_warning = "\n⚠️ <b>ENVIRONNEMENT LIVE — ARGENT RÉEL</b>\n" if is_live else ""

        runtime_badge = ""
        if self._orchestrator is not None:
            try:
                st = self._orchestrator.get_slot_runtime_state(slot.slot_id)
                icon = self._get_state_icon(st)
                st_name = getattr(st, "value", str(st))
                runtime_badge = f"\n⚡ <b>État Runtime :</b> {icon} <b>{st_name}</b>\n"
            except Exception:
                pass

        streams_block = self._format_slot_streams_block(config)

        sl_mon = config.stop_loss_monitor_timeframe.upper() if config.stop_loss_monitor_timeframe else "—"
        tp_mon = config.take_profit_monitor_timeframe.upper() if config.take_profit_monitor_timeframe else "—"
        risk_unit = "USDT" if config.risk_type == RiskType.FIXED else "%"

        if config.max_trades is not None:
            trades_rem = max(0, config.max_trades - executed_count)
            trades_status_lines = (
                f"• <b>Trades max :</b> <code>{config.max_trades}</code>\n"
                f"• <b>Trades exécutés :</b> <code>{executed_count} / {config.max_trades}</code>\n"
                f"• <b>Trades restants :</b> <code>{trades_rem}</code>\n"
            )
        else:
            trades_status_lines = (
                f"• <b>Trades max :</b> <code>∞ Illimité</code>\n"
                f"• <b>Trades exécutés :</b> <code>{executed_count}</code>\n"
            )

        err_block = f"\n❌ <b>Erreur de validation :</b> {error_msg}\n" if error_msg else ""

        htf_raw, ltf_raw, profile_label = self._resolve_slot_htf_ltf(config)
        return (
            f"{status_header}"
            f"🎰 <b>SLOT {slot.slot_id}</b>\n\n"
            f"🌐 <b>Environnement :</b> {env_label}"
            f"{live_warning}"
            f"{runtime_badge}\n"
            f"📊 <b>STRATÉGIE</b>\n"
            f"• <b>Actif :</b> <code>{config.asset_symbol}</code>\n"
            f"• <b>Stratégie :</b> {config.strategy.name} (<code>{config.strategy.code}</code>)\n"
            f"• <b>HTF :</b> <code>{htf_raw.upper()}</code>\n"
            f"• <b>LTF :</b> <code>{ltf_raw.upper()}</code> "
            f"(<i>{profile_label}</i>)\n\n"
            f"{streams_block}"
            f"⚙️ <b>EXÉCUTION</b>\n"
            f"• <b>Mode :</b> <b>{config.execution_mode.value.upper()}</b>\n"
            + (
                f"• <b>Capital initial (Paper) :</b> <code>"
                + (f"{config.paper_initial_capital:g} USDT" if config.paper_initial_capital is not None else "Non défini")
                + "</code>\n"
                + (
                    (
                        lambda bal: (
                            f"• <b>Solde virtuel actuel :</b> <code>{bal.available_balance} USDT</code> "
                            f"(équité <code>{bal.equity} USDT</code>)\n"
                            if bal is not None and getattr(bal, "account_id", "") == f"paper:{slot.slot_id}"
                            else ""
                        )
                    )(
                        getattr(getattr(self._orchestrator, "_paper_engine", None), "get_balance", lambda _sid: None)(slot.slot_id)
                        if self._orchestrator is not None
                        else None
                    )
                )
                if slot.trading_mode == TradingEnvironment.PAPER
                else ""
            )
            + f"• <b>Capital max / trade :</b> <code>{config.capital_max:g} USDT</code>\n"
            f"• <b>Positions max :</b> <code>{config.max_positions}</code>\n"
            f"{trades_status_lines}\n"
            f"⚠️ <b>RISQUE</b>\n"
            f"• <b>Type :</b> <code>{config.risk_type.value.upper()}</code>\n"
            f"• <b>Risque max :</b> <code>{config.risk_max:g} {risk_unit}</code>\n"
            f"• <b>Levier max :</b> <code>{config.leverage_max}x</code>\n\n"
            f"🛡️ <b>GESTION TP/SL (NOUVELLES POSITIONS)</b>\n"
            f"• <b>Mode :</b> <b>{config.tp_sl_mode}</b>\n"
            f"• <b>Break-Even :</b> {'✅ Activé' if config.break_even_enabled else '❌ Désactivé'}\n"
            f"• <b>Trailing Stop :</b> {'✅ Activé' if config.trailing_stop_enabled else '❌ Désactivé'}\n"
            f"• <b>SL Monitor :</b> <code>{sl_mon}</code>\n"
            f"• <b>Dynamic TP :</b> {'✅ Activé' if config.dynamic_take_profit_enabled else '❌ Désactivé'}\n"
            f"• <b>TP Monitor :</b> <code>{tp_mon}</code>\n"
            f"{err_block}"
        )

    async def show_configured_slots(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche la liste récapitulative des slots actuellement configurés et leur état runtime.
        Opération purement informative (read-only, aucune écriture SQLite).
        """
        user_id = update.effective_user.id if update.effective_user else "default"
        self.cancel_waiting_input(user_id)

        # 1. Parcourir les 15 slots et vérifier s'ils ont une configuration persistée
        configured_demo: list[tuple[Slot, SlotConfig, Any]] = []
        configured_live: list[tuple[Slot, SlotConfig, Any]] = []
        all_configured_slots: list[Slot] = []

        for slot in ALL_SLOTS:
            config = await self._repository.get(slot=slot)
            if config is not None:
                all_configured_slots.append(slot)
                st = None
                if self._orchestrator is not None:
                    try:
                        st = self._orchestrator.get_slot_runtime_state(slot.slot_id)
                    except Exception:
                        st = None
                if slot.trading_mode == TradingEnvironment.LIVE:
                    configured_live.append((slot, config, st))
                else:
                    configured_demo.append((slot, config, st))

        total_configured = len(all_configured_slots)
        total_unconfigured = len(ALL_SLOTS) - total_configured

        lines = ["📋 <b>SLOTS CONFIGURÉS</b>\n"]

        if total_configured == 0:
            lines.append("<i>Aucun slot n'est actuellement configuré dans SQLite.</i>\n")
        else:
            if configured_demo:
                lines.append("🧪 <b>DEMO</b>\n")
                for slot, config, st in configured_demo:
                    num = slot.slot_id.split("-")[-1]
                    icon = self._get_state_icon(st) if st else "⚪"
                    st_label = getattr(st, "value", str(st)) if st else "CONFIGURED"
                    lines.append(
                        f"<b>[{num} • {slot.slot_id}]</b>\n"
                        f"• Actif : <code>{config.asset_symbol}</code>\n"
                        f"• État : {icon} <b>{st_label}</b>\n"
                    )

            if configured_live:
                lines.append("🔴 <b>LIVE</b>\n")
                for slot, config, st in configured_live:
                    num = slot.slot_id.split("-")[-1]
                    icon = self._get_state_icon(st) if st else "⚪"
                    st_label = getattr(st, "value", str(st)) if st else "CONFIGURED"
                    lines.append(
                        f"<b>[{num} • {slot.slot_id}]</b>\n"
                        f"• Actif : <code>{config.asset_symbol}</code>\n"
                        f"• État : {icon} <b>{st_label}</b>\n"
                    )

        lines.append("📊 <b>RÉSUMÉ</b>\n")
        lines.append(f"• <b>Configurés :</b> {total_configured} / {len(ALL_SLOTS)}")
        lines.append(f"• <b>DEMO :</b> {len(configured_demo)}")
        lines.append(f"• <b>LIVE :</b> {len(configured_live)}")
        lines.append(f"• <b>Non configurés :</b> {total_unconfigured}")

        text = "\n".join(lines)
        keyboard = TelegramMenus.configured_slots_menu(all_configured_slots)

        if update.callback_query:
            await self._safe_edit_message(
                update.callback_query,
                text=text,
                parse_mode="HTML",
                reply_markup=keyboard,
            )
        elif update.message:
            await update.message.reply_text(
                text=text,
                parse_mode="HTML",
                reply_markup=keyboard,
            )

    async def show_streams_status(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """
        Affiche l'état réel des flux WebSocket Spot (et Futures).
        Opération purement informative (read-only, aucune écriture SQLite ni ordre OKX).
        """
        user_id = update.effective_user.id if update.effective_user else "default"
        self.cancel_waiting_input(user_id)

        lines = ["📡 <b>ÉTAT DES FLUX MARCHÉ</b>\n"]

        # SPOT WEBSOCKET
        spot_ws = self._spot_ws
        if spot_ws is not None and spot_ws.is_connected:
            metrics = spot_ws.get_metrics()
            stream_list = spot_ws.subscribed_streams()
            lines.append("🟢 <b>SPOT WEBSOCKET</b>")
            lines.append("• <b>Connexion :</b> CONNECTÉE")
            lines.append(f"• <b>Streams :</b> {len(stream_list)}\n")

            if stream_list:
                for stream in stream_list:
                    parts = stream.split("@kline_")
                    sym = parts[0].upper()
                    tf = parts[1].upper() if len(parts) > 1 else ""
                    last_at = spot_ws.last_candle_received_at.get(stream, "Aucune")
                    status_reception = "OK" if last_at != "Aucune" else "En attente"
                    lines.append(f"<b>{sym} • {tf}</b>")
                    lines.append(f"• Dernière bougie : {last_at}")
                    lines.append(f"• Réception : {status_reception}\n")
            else:
                lines.append("<i>Aucun stream Spot souscrit actuellement.</i>\n")

            lines.append("📊 <b>RÉCEPTION SPOT</b>")
            lines.append(f"• Bougies reçues : {metrics['candles_received_count']}")
            lines.append(f"• Reconnexions : {metrics['reconnect_count']}")
            lines.append(f"• Erreurs : {metrics.get('last_error') or 0}\n")
        elif spot_ws is not None and spot_ws.is_running:
            lines.append("🟡 <b>SPOT WEBSOCKET</b>")
            lines.append("• <b>Connexion :</b> EN COURS DE CONNEXION")
            lines.append(f"• <b>Streams :</b> {len(spot_ws.streams())}\n")
            lines.append("📊 <b>RÉCEPTION SPOT</b>")
            lines.append(f"• Bougies reçues : {spot_ws.candles_received_count}")
            lines.append(f"• Reconnexions : {spot_ws.reconnect_count}")
            lines.append(f"• Erreurs : {spot_ws.last_error or 0}\n")
        else:
            lines.append("🔴 <b>SPOT WEBSOCKET</b>")
            lines.append("• <b>Connexion :</b> DÉCONNECTÉE")
            lines.append("• <b>Streams :</b> 0\n")
            lines.append("📊 <b>RÉCEPTION SPOT</b>")
            lines.append("• Bougies reçues : 0")
            lines.append("• Reconnexions : 0")
            lines.append("• Erreurs : 0\n")

        text = "\n".join(lines)
        keyboard = TelegramMenus.market_streams_menu()

        if update.callback_query:
            await self._safe_edit_message(
                update.callback_query,
                text=text,
                parse_mode="HTML",
                reply_markup=keyboard,
            )
        elif update.message:
            await update.message.reply_text(
                text=text,
                parse_mode="HTML",
                reply_markup=keyboard,
            )


    async def config_menu_entry(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """Point d'entrée de la gestion des slots."""
        user_id = update.effective_user.id if update.effective_user else "default"
        self.cancel_waiting_input(user_id)

        text = (
            "⚙️ <b>GESTION ET CONFIGURATION DES SLOTS</b>\n\n"
            "Sélectionnez un slot pour afficher ou modifier ses paramètres de trading :"
        )
        keyboard = TelegramMenus.slots_menu()
        if update.callback_query:
            await self._safe_edit_message(
                update.callback_query,
                text=text,
                parse_mode="HTML",
                reply_markup=keyboard,
            )
        elif update.message:
            await update.message.reply_text(
                text=text,
                parse_mode="HTML",
                reply_markup=keyboard,
            )

    async def handle_text_input(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> bool:
        """
        Traite une saisie texte personnalisée (Capital, Risque, Trades Max).
        """
        if not update.message or not update.message.text:
            return False

        if not is_authorized(update):
            return False

        user_id = update.effective_user.id if update.effective_user else "default"
        pending = self._pending_input.get(str(user_id))
        if not pending:
            return False

        slot_id = pending["slot_id"]
        field = pending["field"]
        raw_text = update.message.text.strip().replace(",", ".")
        slot = get_slot(slot_id)
        draft_key = self._get_draft_key(user_id, slot_id)

        try:
            async with self._get_slot_lock(slot_id):
                current_config = self._drafts.get(draft_key) or await self._get_or_init_slot_config(slot)
                if field == "capital":
                    val = float(raw_text)
                    if not math.isfinite(val) or val <= 0:
                        raise ValueError("Le capital maximum doit être un nombre fini strictement positif.")
                    draft_config = self._clone_config(current_config, capital_max=val)
                elif field == "htf":
                    await self._safe_edit_message(
                        query,
                        text=f"📈 <b>Choisir le timeframe supérieur (HTF) pour {slot_id} :</b>",
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.htf_choices_menu(slot_id),
                    )
                elif field == "ltf":
                    await self._safe_edit_message(
                        query,
                        text=f"📉 <b>Choisir le timeframe inférieur (LTF) pour {slot_id} :</b>",
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.ltf_choices_menu(slot_id),
                    )
                elif field == "paper_capital":
                    val = float(raw_text)
                    if not math.isfinite(val) or val <= 0:
                        raise ValueError("Le capital initial Paper doit être un nombre fini strictement positif.")
                    draft_config = self._clone_config(current_config, paper_initial_capital=val)
                elif field == "risk_val":
                    val = float(raw_text)
                    draft_config = self._clone_config(current_config, risk_max=val)
                elif field == "max_trades":
                    if "." in raw_text:
                        raise TypeError("max_trades doit être un entier (int) ou None")
                    val = int(raw_text)
                    draft_config = self._clone_config(current_config, max_trades=val)
                elif field == "leverage":
                    if "." in raw_text:
                        raise TypeError("leverage_max doit être un entier (int)")
                    val = int(raw_text)
                    draft_config = self._clone_config(current_config, leverage_max=val)
                elif field == "sl_tf":
                    val = raw_text.lower()
                    draft_config = self._clone_config(current_config, stop_loss_monitor_timeframe=val)
                else:
                    return False

                self._drafts[draft_key] = draft_config
                self._pending_input.pop(str(user_id), None)
                executed_count = await self._count_executed_trades_for_slot(slot)

            is_live = slot.trading_mode == TradingEnvironment.LIVE
            summary_text = self._format_slot_display(
                slot=slot,
                config=draft_config,
                is_draft=True,
                executed_count=executed_count,
            )
            await update.message.reply_text(
                text=summary_text + "\n❓ <b>Confirmer la sauvegarde ?</b>",
                parse_mode="HTML",
                reply_markup=TelegramMenus.confirmation_menu(slot_id, is_live=is_live),
            )
            return True

        except Exception as exc:
            err_text = (
                f"❌ <b>Valeur invalide ({raw_text}) :</b> {exc}\n\n"
                f"Veuillez saisir une valeur correcte (ou cliquez sur Annuler) :"
            )
            await update.message.reply_text(
                text=err_text,
                parse_mode="HTML",
                reply_markup=TelegramMenus.prompt_cancel_menu(slot_id),
            )
            return True

    async def handle_callback(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
    ) -> None:
        """Routeur central des callbacks de configuration (pattern ^cfg_)."""
        query = update.callback_query
        if query is None or query.data is None:
            return

        if not is_authorized(update):
            await query.answer("Accès non autorisé.", show_alert=True)
            return

        data = query.data
        user_id = update.effective_user.id if update.effective_user else "default"

        # Vérification stricte de l'isolation environnementale sur tous les callbacks de slot
        if data.startswith(("cfg_slot:", "cfg_prompt:", "cfg_edit:", "cfg_toggle:", "cfg_set:", "cfg_save:", "cfg_cancel:")):
            parts = data.split(":")
            if len(parts) >= 2:
                ok_env, env_err = self._validate_slot_env_context(user_id, parts[1])
                if not ok_env:
                    await query.answer(env_err or "Action refusée.", show_alert=True)
                    return

        await query.answer()

        # Toute action par bouton annule une saisie texte précédente en attente
        if not data.startswith("cfg_prompt:"):
            self.cancel_waiting_input(user_id)

        # 0. Menu de configuration isolé par environnement : cfg_env:<paper|demo>
        if data.startswith("cfg_env:"):
            env_name = data.split(":", 1)[1].lower()
            if env_name not in ("paper", "demo"):
                await query.answer("🔒 Environnement LIVE strictement verrouillé dans Mini-Stark.", show_alert=True)
                return
            self._set_active_env(user_id, env_name)
            label = "PAPER TRADING (3 slots isolés)" if env_name == "paper" else "OKX DEMO (3 slots isolés)"
            await self._safe_edit_message(
                query,
                text=(
                    f"⚙️ <b>CONFIGURATION — {label}</b>\n"
                    "━━━━━━━━━━━━━━━━━━━━\n"
                    "Sélectionnez un slot à configurer :"
                ),
                parse_mode="HTML",
                reply_markup=TelegramMenus.slots_menu_for_env(env_name),
            )
            return

        # 1. Retour à la liste des slots
        if data == "cfg_list":
            await self.config_menu_entry(update, context)
            return

        # 1bis. Vue récapitulative des slots configurés et état runtime
        if data == "cfg_configured_slots":
            await self.show_configured_slots(update, context)
            return

        # 1ter. Vue d'état des flux marché (Spot / Futures)
        if data in ("cfg_streams_status", "mkt_streams_status"):
            await self.show_streams_status(update, context)
            return

        # 2. Affichage d'un slot spécifique : cfg_slot:<slot_id>
        if data.startswith("cfg_slot:"):
            slot_id = data.split(":", 1)[1]
            slot = get_slot(slot_id)
            draft_key = self._get_draft_key(user_id, slot_id)
            config = self._drafts.get(draft_key)
            is_draft = config is not None

            if config is None:
                config = await self._get_or_init_slot_config(slot)

            executed_count = await self._count_executed_trades_for_slot(slot)
            text = self._format_slot_display(slot=slot, config=config, is_draft=is_draft, executed_count=executed_count)
            keyboard = TelegramMenus.slot_details_menu(slot_id)
            await self._safe_edit_message(query, text=text, parse_mode="HTML", reply_markup=keyboard)
            return

        # 2bis. Demande de valeur personnalisée : cfg_prompt:<slot_id>:<field>
        if data.startswith("cfg_prompt:"):
            _, slot_id, field = data.split(":", 2)
            slot = get_slot(slot_id)
            draft_key = self._get_draft_key(user_id, slot_id)
            current_config = self._drafts.get(draft_key) or await self._get_or_init_slot_config(slot)

            self._pending_input[str(user_id)] = {"slot_id": slot_id, "field": field}

            if field == "capital":
                prompt_text = (
                    f"💰 <b>Valeur personnalisée — Capital Max pour {slot_id}</b>\n\n"
                    f"Entrez le capital maximum en <b>USDT</b> (nombre strictement positif > 0, ex: <code>20</code>, <code>25</code>, <code>37.5</code>) :\n\n"
                    f"<i>Envoyez simplement la valeur par message texte.</i>"
                )
            elif field == "risk_val":
                unit = "USDT" if current_config.risk_type == RiskType.FIXED else "%"
                prompt_text = (
                    f"⚠️ <b>Valeur personnalisée — Risque Max ({current_config.risk_type.value}) pour {slot_id}</b>\n\n"
                    f"Entrez la limite de risque max en <b>{unit}</b> (nombre strictement positif > 0, ex: <code>25</code>) :\n\n"
                    f"<i>Envoyez simplement la valeur par message texte.</i>"
                )
            elif field == "max_trades":
                prompt_text = (
                    f"🎯 <b>Valeur personnalisée — Trades Max pour {slot_id}</b>\n\n"
                    f"Entrez le nombre maximum de trades cumulés pour {slot_id} (entier ≥ 1, ex: <code>7</code>, <code>15</code>, <code>250</code>) :\n\n"
                    f"<i>Envoyez simplement la valeur par message texte.</i>"
                )
            elif field == "leverage":
                prompt_text = (
                    f"⚡ <b>Valeur personnalisée — Levier Max pour {slot_id}</b>\n\n"
                    f"Entrez le levier maximum en nombre entier strictement positif (ex: <code>7</code>, <code>10</code>, <code>15</code>, <code>20</code>) :\n\n"
                    f"<i>Envoyez simplement la valeur par message texte.</i>"
                )
            elif field == "sl_tf":
                prompt_text = (
                    f"⏱️ <b>Valeur personnalisée — Timeframe SL Monitor pour {slot_id}</b>\n\n"
                    f"Entrez un timeframe unitaire valide supporté par OKX (ex: <code>1m</code>, <code>3m</code>, <code>5m</code>, <code>15m</code>, <code>30m</code>, <code>1h</code>) :\n\n"
                    f"<i>Envoyez simplement la valeur par message texte.</i>"
                )
            else:
                return

            await self._safe_edit_message(
                query,
                text=prompt_text,
                parse_mode="HTML",
                reply_markup=TelegramMenus.prompt_cancel_menu(slot_id),
            )
            return

        # 3. Choix d'un paramètre à éditer : cfg_edit:<slot_id>:<field>
        if data.startswith("cfg_edit:"):
            _, slot_id, field = data.split(":", 2)
            slot = get_slot(slot_id)

            if field == "asset":
                await self._safe_edit_message(
                    query,
                    text=f"🪙 <b>Choisir un actif pour le slot {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.assets_choices_menu(slot_id),
                )
            elif field == "strategy":
                await self._safe_edit_message(
                    query,
                    text=f"🧠 <b>Choisir une stratégie pour le slot {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.strategies_choices_menu(slot_id),
                )
            elif field == "strat_tf":
                await self._safe_edit_message(
                    query,
                    text=f"⏱️ <b>Choisir le Timeframe Stratégie (Dual-Frame HTF/LTF) pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.strategy_timeframes_choices_menu(slot_id),
                )
            elif field == "sl_tf":
                await self._safe_edit_message(
                    query,
                    text=f"⏱️ <b>Choisir le Timeframe de surveillance Dynamic SL pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.monitor_timeframes_choices_menu(slot_id, "sl_tf"),
                )
            elif field == "tp_tf":
                await self._safe_edit_message(
                    query,
                    text=f"⏱️ <b>Choisir le Timeframe de surveillance Dynamic TP pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.monitor_timeframes_choices_menu(slot_id, "tp_tf"),
                )
            elif field == "mode":
                await self._safe_edit_message(
                    query,
                    text=f"⚙️ <b>Choisir le mode d'exécution pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.modes_choices_menu(slot_id),
                )
            elif field == "capital":
                await self._safe_edit_message(
                    query,
                    text=f"💰 <b>Choisir le capital max (USDT) pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.capital_choices_menu(slot_id),
                )
            elif field == "risk_type":
                await self._safe_edit_message(
                    query,
                    text=f"🎯 <b>Choisir le type de risque pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.risk_type_choices_menu(slot_id),
                )
            elif field == "risk_val":
                draft_key = self._get_draft_key(user_id, slot_id)
                current_config = self._drafts.get(draft_key) or await self._get_or_init_slot_config(slot)
                await self._safe_edit_message(
                    query,
                    text=f"📊 <b>Choisir la limite de risque max ({current_config.risk_type.value}) pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.risk_max_choices_menu(slot_id, current_config.risk_type),
                )
            elif field == "leverage":
                await self._safe_edit_message(
                    query,
                    text=f"⚡ <b>Choisir le levier max pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.leverage_choices_menu(slot_id),
                )
            elif field == "max_pos":
                await self._safe_edit_message(
                    query,
                    text=f"🔢 <b>Choisir le nombre max de positions pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.max_positions_choices_menu(slot_id),
                )
            elif field == "htf":
                await self._safe_edit_message(
                    query,
                    text=f"📈 <b>Choisir le timeframe supérieur (HTF) pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.htf_choices_menu(slot_id),
                )
            elif field == "ltf":
                await self._safe_edit_message(
                    query,
                    text=f"📉 <b>Choisir le timeframe inférieur (LTF) pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.ltf_choices_menu(slot_id),
                )
            elif field == "paper_capital":
                self._pending_input[str(user_id)] = {"slot_id": slot_id, "field": "paper_capital"}
                await self._safe_edit_message(
                    query,
                    text=(
                        f"🏦 <b>Capital initial Paper pour {slot_id} :</b>\n"
                        "Choisissez un montant ou envoyez un montant libre en USDT (ex. <code>1500</code>).\n"
                        "<i>Un compte déjà initialisé conserve son solde et son historique.</i>"
                    ),
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.paper_initial_capital_choices_menu(slot_id),
                )
            elif field == "tp_sl_mode":
                await self._safe_edit_message(
                    query,
                    text=f"🛡️ <b>Choisir le mode TP/SL pour {slot_id} :</b>\n<i>(S'applique uniquement aux nouvelles positions.)</i>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.tp_sl_mode_choices_menu(slot_id),
                )
            elif field == "max_trades":
                await self._safe_edit_message(
                    query,
                    text=f"🎯 <b>Choisir le quota max de trades pour {slot_id} :</b>",
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.max_trades_choices_menu(slot_id),
                )
            return

        # 4. Bascule de booléens (DSL / DTP) : cfg_toggle:<slot_id>:<field>
        if data.startswith("cfg_toggle:"):
            _, slot_id, toggle_field = data.split(":", 2)
            slot = get_slot(slot_id)
            draft_key = self._get_draft_key(user_id, slot_id)
            async with self._get_slot_lock(slot_id):
                current_config = self._drafts.get(draft_key) or await self._get_or_init_slot_config(slot)

                # Cloner pour modification dans le draft
                tp_sl_mode = current_config.tp_sl_mode
                be_enabled = current_config.break_even_enabled
                trail_enabled = current_config.trailing_stop_enabled
                dsl = current_config.dynamic_stop_loss_enabled
                dtp = current_config.dynamic_take_profit_enabled

                if toggle_field == "dsl":
                    dsl = not dsl
                    be_enabled = dsl
                    trail_enabled = dsl
                    tp_sl_mode = "DYNAMIC" if (dsl or dtp) else "FIXED"
                elif toggle_field == "be":
                    be_enabled = not be_enabled
                    if not be_enabled:
                        trail_enabled = False
                    dsl = be_enabled or trail_enabled
                elif toggle_field == "trail":
                    trail_enabled = not trail_enabled
                    dsl = be_enabled or trail_enabled
                elif toggle_field == "dtp":
                    dtp = not dtp

                executed_count = await self._count_executed_trades_for_slot(slot)

                try:
                    draft_config = self._clone_config(
                        current_config,
                        dynamic_stop_loss_enabled=dsl,
                        dynamic_take_profit_enabled=dtp,
                        tp_sl_mode=tp_sl_mode,
                        break_even_enabled=be_enabled,
                        trailing_stop_enabled=trail_enabled,
                    )
                    self._drafts[draft_key] = draft_config
                    summary_text = self._format_slot_display(
                        slot=slot,
                        config=draft_config,
                        is_draft=True,
                        executed_count=executed_count,
                    )
                    is_live = slot.trading_mode == TradingEnvironment.LIVE
                    await self._safe_edit_message(
                        query,
                        text=summary_text + "\n❓ <b>Confirmer la sauvegarde ?</b>",
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.confirmation_menu(slot_id, is_live=is_live),
                    )
                except Exception as e:
                    err_text = self._format_slot_display(
                        slot=slot,
                        config=current_config,
                        error_msg=str(e),
                        executed_count=executed_count,
                    )
                    await self._safe_edit_message(
                        query,
                        text=err_text,
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.slot_details_menu(slot_id),
                    )
            return

        # 5. Application d'une nouvelle valeur : cfg_set:<slot_id>:<field>:<val>
        if data.startswith("cfg_set:"):
            parts = data.split(":", 3)
            slot_id = parts[1]
            field = parts[2]
            val = parts[3]
            slot = get_slot(slot_id)
            draft_key = self._get_draft_key(user_id, slot_id)
            async with self._get_slot_lock(slot_id):
                current_config = self._drafts.get(draft_key) or await self._get_or_init_slot_config(slot)

                asset_sym = current_config.asset_symbol
                strat = current_config.strategy
                strat_tf = current_config.strategy_timeframe_profile
                tf_roles = current_config.timeframe_roles
                mode = current_config.execution_mode
                cap = current_config.capital_max
                r_type = current_config.risk_type
                r_val = current_config.risk_max
                lev = current_config.leverage_max
                max_pos = current_config.max_positions
                max_tr = current_config.max_trades
                dsl = current_config.dynamic_stop_loss_enabled
                dtp = current_config.dynamic_take_profit_enabled
                tp_sl_mode = current_config.tp_sl_mode
                be_enabled = current_config.break_even_enabled
                trail_enabled = current_config.trailing_stop_enabled
                paper_init_cap = current_config.paper_initial_capital
                sl_tf = current_config.stop_loss_monitor_timeframe
                tp_tf = current_config.take_profit_monitor_timeframe

                if field == "asset":
                    chosen_asset = get_asset(val)
                    asset_sym = chosen_asset.symbol

                    # Règle OKX Demo : interdire le même instrument simultanément sur plusieurs slots DEMO.
                    # Règle Paper Trading : autoriser le même actif sur plusieurs slots PAPER.
                    if slot.trading_mode == TradingEnvironment.DEMO:
                        from core.slot_registry import DEMO_SLOTS
                        from market.okx_market_data import okx_inst_id
                        from market.subscriptions import MarketType

                        target_inst = okx_inst_id(MarketType.FUTURES, asset_sym)
                        for other_slot in DEMO_SLOTS:
                            if other_slot.slot_id == slot.slot_id:
                                continue
                            other_cfg = await self._repository.get(slot=other_slot)
                            if other_cfg is None:
                                continue
                            other_inst = okx_inst_id(MarketType.FUTURES, other_cfg.asset_symbol)
                            if other_inst == target_inst:
                                executed_count = await self._count_executed_trades_for_slot(slot)
                                err_msg = (
                                    f"Actif refusé en OKX Demo : {asset_sym} ({target_inst}) est déjà "
                                    f"sélectionné dans le slot {other_slot.slot_id}. "
                                    f"Chaque slot OKX Demo doit utiliser un instrument distinct."
                                )
                                err_text = self._format_slot_display(
                                    slot=slot,
                                    config=current_config,
                                    error_msg=err_msg,
                                    executed_count=executed_count,
                                )
                                await self._safe_edit_message(
                                    query,
                                    text=err_text,
                                    parse_mode="HTML",
                                    reply_markup=TelegramMenus.slot_details_menu(slot_id),
                                )
                                return
                elif field == "strategy":
                    if val == "strategy_3":
                        await query.answer(
                            "🚧 Strategy_3 est un emplacement réservé non implémenté.",
                            show_alert=True,
                        )
                        return
                    strat = get_strategy(val)
                elif field == "strat_tf":
                    strat_tf = get_profile(int(val))
                    from core.models.timeframe_roles import TimeframeRoleConfig
                    tf_roles = TimeframeRoleConfig.from_legacy_profile(strat_tf)
                elif field in ("htf", "ltf"):
                    from core.models.timeframe_roles import (
                        TIMEFRAME_MINUTES,
                        TimeframeRoleConfig,
                        validate_timeframe,
                    )
                    from market.okx_market_data import TIMEFRAME_TO_BAR

                    try:
                        chosen_tf = validate_timeframe(val)
                    except (ValueError, TypeError):
                        chosen_tf = ""
                    if not chosen_tf or chosen_tf not in TIMEFRAME_TO_BAR:
                        executed_count = await self._count_executed_trades_for_slot(slot)
                        err_text = self._format_slot_display(
                            slot=slot,
                            config=current_config,
                            error_msg=f"Timeframe '{val}' non supporté par OKX.",
                            executed_count=executed_count,
                        )
                        await self._safe_edit_message(
                            query,
                            text=err_text,
                            parse_mode="HTML",
                            reply_markup=TelegramMenus.slot_details_menu(slot_id),
                        )
                        return

                    cur_htf = (
                        current_config.timeframe_roles.get("context")
                        if current_config.timeframe_roles is not None
                        else current_config.strategy_timeframe_profile.htf
                    )
                    cur_ltf = (
                        current_config.timeframe_roles.get("entry")
                        if current_config.timeframe_roles is not None
                        else current_config.strategy_timeframe_profile.ltf
                    )
                    new_htf = chosen_tf if field == "htf" else cur_htf
                    new_ltf = chosen_tf if field == "ltf" else cur_ltf

                    if TIMEFRAME_MINUTES[new_htf] <= TIMEFRAME_MINUTES[new_ltf]:
                        executed_count = await self._count_executed_trades_for_slot(slot)
                        err_text = self._format_slot_display(
                            slot=slot,
                            config=current_config,
                            error_msg=(
                                f"Combinaison invalide : HTF ({new_htf.upper()}) doit être "
                                f"strictement supérieur à LTF ({new_ltf.upper()})."
                            ),
                            executed_count=executed_count,
                        )
                        await self._safe_edit_message(
                            query,
                            text=err_text,
                            parse_mode="HTML",
                            reply_markup=TelegramMenus.slot_details_menu(slot_id),
                        )
                        return

                    tf_roles = TimeframeRoleConfig(
                        roles={
                            "context": new_htf,
                            "liquidity": new_ltf,
                            "structure": new_ltf,
                            "entry": new_ltf,
                        },
                        trigger_role="entry",
                    )
                    strat_tf = None
                elif field == "mode":
                    mode = TradingMode(val)
                elif field == "capital":
                    cap = float(val)
                elif field == "htf":
                    await self._safe_edit_message(
                        query,
                        text=f"📈 <b>Choisir le timeframe supérieur (HTF) pour {slot_id} :</b>",
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.htf_choices_menu(slot_id),
                    )
                elif field == "ltf":
                    await self._safe_edit_message(
                        query,
                        text=f"📉 <b>Choisir le timeframe inférieur (LTF) pour {slot_id} :</b>",
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.ltf_choices_menu(slot_id),
                    )
                elif field == "paper_capital":
                    parsed_pc = float(val)
                    if not math.isfinite(parsed_pc) or parsed_pc <= 0:
                        raise ValueError("Le capital initial Paper doit être un nombre fini strictement positif.")
                    paper_init_cap = parsed_pc
                    self._pending_input.pop(str(user_id), None)
                elif field == "risk_type":
                    r_type = RiskType(val)
                    # Réajuster par défaut à une valeur standard valide pour le type
                    r_val = 10.0 if r_type == RiskType.FIXED else 1.0
                elif field == "risk_val":
                    r_val = float(val)
                elif field == "leverage":
                    lev = int(val)
                elif field == "max_pos":
                    max_pos = int(val)
                elif field == "max_trades":
                    max_tr = None if val == "none" else int(val)
                elif field == "sl_tf":
                    sl_tf = None if val == "none" else val.lower()
                elif field == "tp_tf":
                    tp_tf = None if val == "none" else val.lower()
                elif field == "htf":
                    await self._safe_edit_message(
                        query,
                        text=f"📈 <b>Choisir le timeframe supérieur (HTF) pour {slot_id} :</b>",
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.htf_choices_menu(slot_id),
                    )
                elif field == "ltf":
                    await self._safe_edit_message(
                        query,
                        text=f"📉 <b>Choisir le timeframe inférieur (LTF) pour {slot_id} :</b>",
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.ltf_choices_menu(slot_id),
                    )
                elif field == "paper_capital":
                    self._pending_input[str(user_id)] = {"slot_id": slot_id, "field": "paper_capital"}
                    await self._safe_edit_message(
                        query,
                        text=(
                            f"🏦 <b>Capital initial Paper pour {slot_id} :</b>\n"
                            "Choisissez un montant ou envoyez un montant libre en USDT (ex. <code>1500</code>).\n"
                            "<i>Un compte déjà initialisé conserve son solde et son historique.</i>"
                        ),
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.paper_initial_capital_choices_menu(slot_id),
                    )
                elif field == "tp_sl_mode":
                    chosen_mode = val.strip().upper()
                    tp_sl_mode = chosen_mode
                    if chosen_mode == "FIXED":
                        be_enabled = False
                        trail_enabled = False
                        dsl = False
                        dtp = False
                    elif chosen_mode == "DYNAMIC":
                        be_enabled = True
                        trail_enabled = True
                        dsl = True
                        dtp = False  # D1 : Dynamic TP désactivé par défaut

                executed_count = await self._count_executed_trades_for_slot(slot)

                try:
                    draft_config = SlotConfig(
                        asset_symbol=asset_sym,
                        strategy=strat,
                        strategy_timeframe_profile=strat_tf,
                        timeframe_roles=tf_roles,
                        execution_mode=mode,
                        capital_max=cap,
                        risk_type=r_type,
                        risk_max=r_val,
                        leverage_max=lev,
                        max_positions=max_pos,
                        max_trades=max_tr,
                        dynamic_stop_loss_enabled=dsl,
                        dynamic_take_profit_enabled=dtp,
                        stop_loss_monitor_timeframe=sl_tf,
                        take_profit_monitor_timeframe=tp_tf,
                        tp_sl_mode=tp_sl_mode,
                        break_even_enabled=be_enabled,
                        trailing_stop_enabled=trail_enabled,
                        paper_initial_capital=paper_init_cap,
                    )
                    self._drafts[draft_key] = draft_config
                    is_live = slot.trading_mode == TradingEnvironment.LIVE
                    summary_text = self._format_slot_display(
                        slot=slot,
                        config=draft_config,
                        is_draft=True,
                        executed_count=executed_count,
                    )
                    await self._safe_edit_message(
                        query,
                        text=summary_text + "\n❓ <b>Confirmer la sauvegarde ?</b>",
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.confirmation_menu(slot_id, is_live=is_live),
                    )
                except Exception as e:
                    err_text = self._format_slot_display(
                        slot=slot,
                        config=current_config,
                        error_msg=str(e),
                        executed_count=executed_count,
                    )
                    await self._safe_edit_message(
                        query,
                        text=err_text,
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.slot_details_menu(slot_id),
                    )
            return

        # 6. Sauvegarde confirmée : cfg_save:<slot_id>
        if data.startswith("cfg_save:"):
            slot_id = data.split(":", 1)[1]
            slot = get_slot(slot_id)
            draft_key = self._get_draft_key(user_id, slot_id)

            async with self._get_slot_lock(slot_id):
                draft_config = self._drafts.get(draft_key)
                if draft_config is None:
                    draft_config = await self._get_or_init_slot_config(slot)

                try:
                    # 1. Écriture dans SQLite local
                    await self._repository.update(slot=slot, config=draft_config)
                    # 2. Nettoyage du brouillon en mémoire
                    self._drafts.pop(draft_key, None)
                    # 3. Relecture réelle depuis SQLite local
                    reloaded = await self._repository.get(slot=slot)
                    if reloaded is None:
                        reloaded = draft_config

                    # 3bis. Initialisation idempotente du compte virtuel paper:<slot_id> (jamais de réinitialisation)
                    paper_notice = ""
                    if (
                        slot.trading_mode == TradingEnvironment.PAPER
                        and reloaded.paper_initial_capital is not None
                        and self._orchestrator is not None
                    ):
                        paper_engine = getattr(self._orchestrator, "_paper_engine", None)
                        paper_repo = getattr(paper_engine, "_repository", None) if paper_engine is not None else None
                        if paper_repo is not None and hasattr(paper_repo, "configure_slot_balance_async"):
                            existing_bal = getattr(paper_repo, "_slot_balances", {})
                            existed_before = slot.slot_id in existing_bal
                            await paper_repo.configure_slot_balance_async(
                                slot.slot_id,
                                reloaded.paper_initial_capital,
                            )
                            if existed_before:
                                paper_notice = (
                                    f"\nℹ️ <i>Compte <code>paper:{slot.slot_id}</code> déjà initialisé : "
                                    "solde et historique conservés (non réinitialisés).</i>\n"
                                )
                            else:
                                paper_notice = (
                                    f"\n✅ <i>Compte <code>paper:{slot.slot_id}</code> initialisé à "
                                    f"{reloaded.paper_initial_capital:g} USDT.</i>\n"
                                )

                    # 4. Actualisation immédiate du runtime SlotOrchestrator (en mémoire)
                    if self._orchestrator is not None:
                        try:
                            await self._orchestrator.reload_slot_config(slot_id, config=reloaded)
                        except Exception as orch_err:
                            logger.warning(
                                f"Telegram cfg_save : impossible d'actualiser l'orchestrateur pour {slot_id} ({orch_err})"
                            )

                    executed_count = await self._count_executed_trades_for_slot(slot)
                    needs_bg_sync = any(
                        comp is not None for comp in (self._registry, self._worker)
                    )

                    # 5. Confirmation immédiate sans attendre le warm-up REST OKX ni la reconfiguration worker
                    if needs_bg_sync:
                        saved_text = (
                            "💾 <b>CONFIGURATION ENREGISTRÉE — SYNCHRONISATION OKX EN COURS…</b>\n"
                            "<i>Les flux marché et le worker sont en cours de mise à jour.</i>\n"
                            + paper_notice
                            + "\n"
                            + self._format_slot_display(
                                slot=slot,
                                config=reloaded,
                                is_draft=False,
                                executed_count=executed_count,
                            )
                        )
                    else:
                        saved_text = (
                            "✅ <b>CONFIGURATION ENREGISTRÉE AVEC SUCCÈS DANS SQLITE !</b>\n"
                            + paper_notice
                            + "\n"
                            + self._format_slot_display(
                                slot=slot,
                                config=reloaded,
                                is_draft=False,
                                executed_count=executed_count,
                            )
                        )
                    await self._safe_edit_message(
                        query,
                        text=saved_text,
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.slot_details_menu(slot_id),
                    )

                    # 6. Synchronisation OKX & reconfiguration worker en tâche de fond dédiée
                    if needs_bg_sync:
                        sync_task = asyncio.create_task(
                            self._background_sync_slot(
                                slot=slot,
                                reloaded=reloaded,
                                query=query,
                                paper_notice=paper_notice,
                                executed_count=executed_count,
                            )
                        )
                        self._sync_tasks.add(sync_task)
                        sync_task.add_done_callback(self._sync_tasks.discard)
                except Exception as exc:
                    executed_count = await self._count_executed_trades_for_slot(slot)
                    err_text = (
                        f"❌ <b>Erreur lors de l'enregistrement dans SQLite :</b> {exc}\n\n"
                        + self._format_slot_display(
                            slot=slot,
                            config=draft_config,
                            is_draft=True,
                            executed_count=executed_count,
                        )
                    )
                    await self._safe_edit_message(
                        query,
                        text=err_text,
                        parse_mode="HTML",
                        reply_markup=TelegramMenus.confirmation_menu(slot_id),
                    )
            return

        # 7. Annulation : cfg_cancel:<slot_id>
        if data.startswith("cfg_cancel:"):
            slot_id = data.split(":", 1)[1]
            slot = get_slot(slot_id)
            draft_key = self._get_draft_key(user_id, slot_id)
            async with self._get_slot_lock(slot_id):
                # Abandon des modifications temporaires
                self._drafts.pop(draft_key, None)
                # Relecture directe de la configuration existante dans SQLite local
                original_config = await self._get_or_init_slot_config(slot)

                executed_count = await self._count_executed_trades_for_slot(slot)
                cancel_text = (
                    "↩️ <b>Modifications annulées. Configuration originale conservée :</b>\n\n"
                    + self._format_slot_display(
                        slot=slot,
                        config=original_config,
                        is_draft=False,
                        executed_count=executed_count,
                    )
                )
                await self._safe_edit_message(
                    query,
                    text=cancel_text,
                    parse_mode="HTML",
                    reply_markup=TelegramMenus.slot_details_menu(slot_id),
                )
            return

    # Méthodes de redirection pour commandes textuelles directes
    async def risk(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        await self.config_menu_entry(update, context)

    async def leverage(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        await self.config_menu_entry(update, context)

    async def strategy(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        await self.config_menu_entry(update, context)

    async def assets(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        await self.config_menu_entry(update, context)

    async def mode(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        await self.config_menu_entry(update, context)

    async def timeframe(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        await self.config_menu_entry(update, context)