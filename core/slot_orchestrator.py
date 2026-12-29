from __future__ import annotations

import asyncio
import math
import time
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
import logging
from typing import TYPE_CHECKING, Any

from config.mode import TradingMode
from config.trading_mode import TradingEnvironment
from core.models.slot import Slot
from core.models.slot_config import SlotConfig
from core.models.timeframe_roles import TimeframeRoleConfig
from core.progression_tracker import ProgressionTracker
from core.slot_registry import ALL_SLOTS, get_slot
from execution.risk_manager import CapitalException
from strategy.models import Signal, SignalStatus, TradeStatus

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from execution.execution_engine import ExecutionEngine
    from storage.signals import SignalRepository
    from storage.sqlite_slot_configs import SqliteSlotConfigRepository


class SlotRuntimeState(str, Enum):
    """
    États runtime opérationnels d'un slot en mémoire.
    Indépendant de DEMO/LIVE, AUTO/MANUAL et des quotas.
    """

    UNCONFIGURED = "UNCONFIGURED"
    CONFIGURED = "CONFIGURED"
    LOADING = "LOADING"
    WAITING_DATA = "WAITING_DATA"
    RUNNING = "RUNNING"
    PAUSED = "PAUSED"
    STOP_PENDING = "STOP_PENDING"
    STOPPED = "STOPPED"
    ERROR = "ERROR"
    QUOTA_REACHED = "QUOTA_REACHED"


@dataclass(slots=True)
class SlotRuntimeContext:
    """
    Contexte runtime interne d'un slot chargé en mémoire.
    """

    slot: Slot
    config: SlotConfig
    state: SlotRuntimeState = SlotRuntimeState.WAITING_DATA
    entry_in_flight: bool = False
    admission_epoch: int = 0
    error_message: str | None = None


@dataclass(slots=True)
class PendingSignal:
    """
    Signal d'entrée en attente de confirmation humaine (Mode MANUAL).
    Conserve le contexte exact, la signature du setup et le timestamp d'émission.
    Implémente __iter__ pour compatibilité tuple (slot, slot_config, signal).
    """

    pending_id: str
    slot: Slot
    slot_config: SlotConfig
    signal: Signal
    setup_signature: tuple
    created_at: float = 0.0

    def __iter__(self):
        return iter((self.slot, self.slot_config, self.signal))


@dataclass(slots=True)
class ManualEntryResult:
    """
    Résultat structuré d'une tentative d'entrée MANUAL.

    Booléen-compatible (rétro-compatible) : bool(result) == result.success.

    - success : True si une position a été ouverte
    - rejected : indique un refus explicite (False si signal introuvable ou
      inconnu, True si admission refusée après avoir récupéré le pending)
    - message : texte de réponse formaté à afficher à l'utilisateur et
      remplaçant le prompt initial (suppression du clavier inline).
      None si succès (le code existant gère déjà le cas de succès) ou si
      rien de particulier à afficher.
    """

    success: bool = False
    rejected: bool = False
    message: str | None = None

    def __bool__(self) -> bool:
        return self.success

    def __eq__(self, other: object) -> bool:
        if isinstance(other, bool):
            return bool(self) == other
        return super().__eq__(other)


class SlotOrchestrator:
    """
    Orchestre le cycle de vie runtime des slots et le routage d'exécution.

    Responsabilités :
    1. Registre runtime interne des slots chargés en mémoire (SlotRuntimeContext).
    2. Gestion du cycle de vie opérationnel (load, unload, start, stop, reload).
    3. Admission atomique à deux phases des signaux d'entrée (ticket, linearisation point).
    4. Routage DEMO / LIVE :
       Sélectionne la passerelle Futures (Testnet vs Production) selon slot.trading_mode.
    5. Filtrage AUTO / MANUAL :
       - AUTO : transmet automatiquement les signaux READY à ExecutionEngine.execute_signal().
       - MANUAL : suspend le signal pour confirmation humaine via Telegram.
    """

    def __init__(
        self,
        *,
        demo_gateway: Any | None = None,
        live_gateway: Any | None = None,
        execution_engine: ExecutionEngine,
        notification_manager: Any | None = None,
        slot_config_repository: SqliteSlotConfigRepository | Any | None = None,
        position_manager: Any | None = None,
        trade_repository: Any | None = None,
        signal_repository: SignalRepository | Any | None = None,
        paper_engine: Any | None = None,
        risk_manager: Any | None = None,
        price_cache: Any | None = None,
        advanced_cache: Any | None = None,
        market_data_client: Any | None = None,
        market_data_provider: str = "OKX_PYTHON",
        execution_exchange: str = "OKX",
        okx_gateway: Any | None = None,
        exchange_adapter: Any | None = None,
    ) -> None:
        self._demo_gateway = demo_gateway
        self._live_gateway = live_gateway
        self._execution_engine = execution_engine
        self._notifications = notification_manager
        self._slot_config_repo = slot_config_repository
        self._position_manager = position_manager or getattr(execution_engine, "_positions", None)
        self._trade_repo = trade_repository or getattr(execution_engine, "_trade_repository", None)
        self._signal_repo = signal_repository
        self._paper_engine = paper_engine
        self._risk_manager = risk_manager or getattr(execution_engine, "_risk", None)
        self._price_cache = price_cache
        self._advanced_cache = advanced_cache or getattr(market_data_client, "advanced_cache", None)
        self._market_data_client = market_data_client
        self._market_data_provider = str(market_data_provider).strip().upper()
        self._execution_exchange = str(execution_exchange).strip().upper()
        self._exchange_adapter = exchange_adapter or getattr(
            execution_engine, "exchange_adapter", None
        )
        self._okx_gateway = okx_gateway or getattr(self._exchange_adapter, "gateway", None)

        # Registre runtime interne : slot_id -> SlotRuntimeContext
        self._slots: dict[str, SlotRuntimeContext] = {}
        self._lock = asyncio.Lock()

        # Buffer des signaux manuels en attente de confirmation
        self._pending_signals: dict[str, tuple[Slot, SlotConfig, Signal]] = {}

        # Tracker d'idempotence de progression des setups SMC
        self._progression_tracker = ProgressionTracker()

    def set_market_data_client(self, market_data_client: Any) -> None:
        self._market_data_client = market_data_client
        client_adv = getattr(market_data_client, "advanced_cache", None)
        if client_adv is not None and self._advanced_cache is None:
            self._advanced_cache = client_adv

    def set_advanced_cache(self, advanced_cache: Any | None) -> None:
        self._advanced_cache = advanced_cache

    @property
    def exchange_adapter(self) -> Any | None:
        return self._exchange_adapter

    def set_exchange_adapter(self, adapter: Any | None) -> None:
        self._exchange_adapter = adapter
        if adapter is not None and self._okx_gateway is None:
            self._okx_gateway = getattr(adapter, "gateway", None)

    @property
    def advanced_cache(self) -> Any | None:
        return self._advanced_cache

    def get_advanced_market_snapshot(self, symbol: str) -> dict[str, Any]:
        """Retourne l'état courant (Open Interest, Funding Rate, Liquidations) d'un symbole Futures."""
        if self._advanced_cache is None:
            return {"open_interest": None, "funding_rate": None, "recent_liquidations": ()}
        sym = symbol.strip().upper()
        return {
            "open_interest": self._advanced_cache.get_open_interest(sym, "FUTURES"),
            "funding_rate": self._advanced_cache.get_funding_rate(sym, "FUTURES"),
            "recent_liquidations": tuple(self._advanced_cache.get_recent_liquidations(sym, "FUTURES")),
        }

    @property
    def progression_tracker(self) -> ProgressionTracker:
        return self._progression_tracker

    @property
    def pending_signals(self) -> dict[str, tuple[Slot, SlotConfig, Signal]]:
        return self._pending_signals

    def purge_pending_signals(self, slot_id: str) -> int:
        """
        Purge tous les signaux manuels en attente associés à un slot
        et révoque toute confirmation d'admission en cours pour ce slot.
        Retourne le nombre de signaux invalidés.
        """
        context = self._slots.get(slot_id)
        if context is not None:
            context.admission_epoch += 1

        to_purge = [
            pid
            for pid, p in self._pending_signals.items()
            if (p.slot.slot_id if hasattr(p, "slot") else p[0].slot_id) == slot_id
        ]
        for pid in to_purge:
            self._pending_signals.pop(pid, None)
        if to_purge:
            logger.info(f"[{slot_id}] {len(to_purge)} signal/signaux MANUAL en attente purgé(s).")
        return len(to_purge)

    # ==========================================================
    # Cycle de vie des Slots (Runtime Lifecycle)
    # ==========================================================

    def load_slot(
        self,
        slot: Slot,
        config: SlotConfig,
    ) -> SlotRuntimeContext:
        """
        Charge ou remplace un slot dans le registre runtime interne.

        Vérifie la validité structurelle du slot, initialise son contexte
        et positionne son état à WAITING_DATA (puisqu'aucun flux WebSocket
        n'est connecté à cette étape).
        """
        # Validation d'appartenance au registre officiel
        official_slot = get_slot(slot.slot_id)
        if official_slot != slot:
            raise ValueError(
                f"Le slot '{slot.slot_id}' ne correspond pas au registre officiel."
            )

        # Invalidation préventive des signaux manuels en attente pour ce slot
        self.purge_pending_signals(slot.slot_id)

        # Transition CONFIGURED -> LOADING -> WAITING_DATA
        context = SlotRuntimeContext(
            slot=slot,
            config=config,
            state=SlotRuntimeState.WAITING_DATA,
        )
        self._slots[slot.slot_id] = context
        self._progression_tracker.reset(slot.slot_id)
        return context

    def unload_slot(self, slot_id: str) -> bool:
        """
        Décharge un slot du registre runtime interne.
        """
        self.purge_pending_signals(slot_id)
        self._progression_tracker.reset(slot_id)
        return self._slots.pop(slot_id, None) is not None

    async def start_slot(self, slot_id: str) -> SlotRuntimeState:
        """
        Active ou réactive un slot dans le runtime.

        Transitions :
        - STOPPED / PAUSED -> WAITING_DATA
        - STOP_PENDING -> Reste STOP_PENDING (interdiction de redémarrer pendant la purge)
        - Si non chargé et repository disponible -> tente le chargement -> WAITING_DATA
        - Si non configuré -> UNCONFIGURED
        """
        async with self._lock:
            context = self._slots.get(slot_id)
            if context is not None:
                if context.state == SlotRuntimeState.STOP_PENDING:
                    return SlotRuntimeState.STOP_PENDING

                if context.state in (
                    SlotRuntimeState.STOPPED,
                    SlotRuntimeState.PAUSED,
                    SlotRuntimeState.ERROR,
                ):
                    context.state = SlotRuntimeState.WAITING_DATA
                    context.error_message = None
                return context.state

            # Tenter le chargement depuis le repository si configuré
            if self._slot_config_repo is not None:
                slot = get_slot(slot_id)
                config = await self._slot_config_repo.get(slot=slot)
                if config is not None:
                    ctx = self.load_slot(slot, config)
                    return ctx.state

            return SlotRuntimeState.UNCONFIGURED

    def _has_open_positions_for_slot(self, context: SlotRuntimeContext) -> bool:
        """Vérifie si un slot possède une position ouverte (PAPER isolé ou DEMO)."""
        if context.slot.trading_mode == TradingEnvironment.PAPER:
            if self._paper_engine is not None:
                return self._paper_engine.count_open_positions_for_slot(context.slot.slot_id) > 0
            return False
        if self._position_manager is not None:
            return self._position_manager.count_for_slot(context.slot) > 0
        return False

    def _has_pending_orders_for_slot(self, context: SlotRuntimeContext) -> bool:
        """Vérifie en mémoire si un slot possède un ordre en attente de réconciliation."""
        if context.slot.trading_mode == TradingEnvironment.PAPER:
            if self._paper_engine is not None:
                paper_repo = getattr(self._paper_engine, "_repository", None)
                if paper_repo is not None and hasattr(paper_repo, "pending_orders"):
                    try:
                        return len(paper_repo.pending_orders(slot_id=context.slot.slot_id)) > 0
                    except Exception:
                        return False
            return False
        if self._execution_engine is not None and hasattr(
            self._execution_engine, "has_pending_orders_for_slot"
        ):
            return bool(self._execution_engine.has_pending_orders_for_slot(context.slot.slot_id))
        return False

    @staticmethod
    def _paper_monitoring_timeframes(config: SlotConfig) -> set[str]:
        """Retourne les timeframes Futures autorisés à alimenter la surveillance Paper d'un slot."""
        tfs: set[str] = set()
        roles_cfg = getattr(config, "timeframe_roles", None)
        if isinstance(roles_cfg, TimeframeRoleConfig):
            tfs.add(roles_cfg.trigger_timeframe.lower())
        elif hasattr(config, "strategy_timeframe_profile") and config.strategy_timeframe_profile is not None:
            ltf = getattr(config.strategy_timeframe_profile, "ltf", None)
            if ltf:
                tfs.add(str(ltf).lower())
        if getattr(config, "dynamic_stop_loss_enabled", False) and getattr(config, "stop_loss_monitor_timeframe", None):
            tfs.add(str(config.stop_loss_monitor_timeframe).lower())
        if getattr(config, "dynamic_take_profit_enabled", False) and getattr(config, "take_profit_monitor_timeframe", None):
            tfs.add(str(config.take_profit_monitor_timeframe).lower())
        return tfs

    def stop_slot(self, slot_id: str) -> SlotRuntimeState:
        """
        Arrête l'activité d'un slot de façon gracieuse (Graceful Stop).

        - Invalide immédiatement tout ticket d'admission en vol (admission_epoch += 1).
        - Purge les signaux manuels en attente.
        - Si une position est ouverte ou une entrée en vol : passe à STOP_PENDING.
        - Si aucune position et aucune entrée en vol : passe immédiatement à STOPPED.
        """
        context = self._slots.get(slot_id)
        if context is None:
            return SlotRuntimeState.UNCONFIGURED

        # Invalidation immédiate de tout ticket d'admission en vol
        context.admission_epoch += 1

        # Purge des signaux manuels en attente
        self.purge_pending_signals(slot_id)

        has_open_position = self._has_open_positions_for_slot(context)
        has_pending_orders = self._has_pending_orders_for_slot(context)
        has_entry_in_flight = context.entry_in_flight

        if has_open_position or has_pending_orders or has_entry_in_flight:
            context.state = SlotRuntimeState.STOP_PENDING
        else:
            context.state = SlotRuntimeState.STOPPED

        self._progression_tracker.reset(slot_id)
        return context.state

    def pause_slot(self, slot_id: str) -> SlotRuntimeState:
        """
        Met en pause l'activité d'un slot dans le runtime.

        Invalide les tickets d'admission en vol, purge les signaux manuels et passe l'état à PAUSED.
        """
        context = self._slots.get(slot_id)
        if context is None:
            return SlotRuntimeState.UNCONFIGURED

        context.admission_epoch += 1
        self.purge_pending_signals(slot_id)
        context.state = SlotRuntimeState.PAUSED
        return context.state

    async def stop_all_slots(self) -> dict[str, SlotRuntimeState]:
        """
        Arrêt d'urgence global (Emergency Stop) :
        Bascule TOUS les slots chargés en mémoire à l'état STOPPED et purge
        les signaux manuels en attente.
        Garantit que plus aucun signal ne peut être exécuté (AUTO ou MANUAL).
        NE FERME AUCUNE POSITION EXISTANTE (conserve les positions ouvertes).
        Opère sous le verrou asyncio pour garantir l'atomicité et l'isolation.
        """
        async with self._lock:
            results: dict[str, SlotRuntimeState] = {}
            for slot_id, context in self._slots.items():
                context.state = SlotRuntimeState.STOPPED
                context.error_message = None
                context.admission_epoch += 1
                context.entry_in_flight = False
                results[slot_id] = SlotRuntimeState.STOPPED
            self._pending_signals.clear()
            return results

    async def reload_slot_config(
        self,
        slot_id: str,
        config: SlotConfig | None = None,
    ) -> SlotRuntimeState:
        """
        Actualise la configuration runtime d'un slot après modification.

        Si aucune config n'est fournie, la lit depuis SlotConfigRepository.
        Si le slot n'est plus configuré en base, il est déchargé du runtime.
        Préserve l'état STOPPED/PAUSED le cas échéant, sinon le place en WAITING_DATA.
        """
        async with self._lock:
            slot = get_slot(slot_id)

            if config is None and self._slot_config_repo is not None:
                config = await self._slot_config_repo.get(slot=slot)

            if config is None:
                self.unload_slot(slot_id)
                return SlotRuntimeState.UNCONFIGURED

            context = self._slots.get(slot_id)
            if context is not None:
                context.config = config
                if context.state != SlotRuntimeState.STOPPED:
                    context.state = SlotRuntimeState.WAITING_DATA
                self._progression_tracker.reset(slot_id)
                self.purge_pending_signals(slot_id)
                return context.state
            else:
                ctx = self.load_slot(slot, config)
                return ctx.state

    def get_slot_runtime_state(self, slot_id: str) -> SlotRuntimeState:
        """
        Retourne l'état runtime actuel d'un slot.
        """
        context = self._slots.get(slot_id)
        if context is not None:
            return context.state
        return SlotRuntimeState.UNCONFIGURED

    def get_slot_context(self, slot_id: str) -> SlotRuntimeContext | None:
        """
        Retourne le contexte runtime d'un slot s'il est chargé.
        """
        return self._slots.get(slot_id)

    def get_loaded_slots(self) -> dict[str, SlotRuntimeContext]:
        """
        Retourne une copie de tous les slots actuellement chargés en mémoire.
        """
        return dict(self._slots)

    def get_active_slots(self) -> dict[str, SlotRuntimeContext]:
        """
        Retourne les slots actifs prêts à recevoir ou traitant des données.
        """
        return {
            sid: ctx
            for sid, ctx in self._slots.items()
            if ctx.state
            in (SlotRuntimeState.WAITING_DATA, SlotRuntimeState.RUNNING)
        }

    async def load_all_configured_slots(
        self,
        slot_config_repository: SqliteSlotConfigRepository | Any | None = None,
    ) -> dict[str, SlotRuntimeState]:
        """
        Parcourt les 15 slots du SlotRegistry et charge tous les slots
        possédant une configuration persistée dans SQLite.
        """
        repo = slot_config_repository or self._slot_config_repo
        if repo is None:
            raise RuntimeError(
                "SqliteSlotConfigRepository requis pour charger les slots configurés."
            )

        results: dict[str, SlotRuntimeState] = {}
        for slot in ALL_SLOTS:
            config = await repo.get(slot=slot)
            if config is not None:
                ctx = self.load_slot(slot, config)
                results[slot.slot_id] = ctx.state
            else:
                results[slot.slot_id] = SlotRuntimeState.UNCONFIGURED

        return results

    # ==========================================================
    # Routage des Passerelles et Exécution
    # ==========================================================

    def get_gateway_for_slot(self, slot: Slot) -> Any:
        """
        Retourne l'adaptateur ou la passerelle DEMO correspondant au `trading_mode` du Slot.
        - `PAPER` : strictement interdit (aucune passerelle exchange).
        - `LIVE` : strictement verrouillé.
        - `DEMO` : adaptateur/gateway OKX Demo.
        """
        if slot.trading_mode == TradingEnvironment.PAPER:
            raise RuntimeError(
                f"VIOLATION ISOLATION : [{slot.slot_id}] Un slot PAPER ne doit accéder à aucune passerelle exchange."
            )
        if slot.trading_mode == TradingEnvironment.LIVE:
            raise RuntimeError(
                f"SÉCURITÉ ABORT : [{slot.slot_id}] Le mode LIVE est strictement verrouillé."
            )
        if slot.trading_mode != TradingEnvironment.DEMO:
            raise ValueError(
                f"[{slot.slot_id}] TradingEnvironment non supporté : {slot.trading_mode}"
            )
        if self._okx_gateway is not None:
            return self._okx_gateway
        if self._exchange_adapter is not None:
            gw = getattr(self._exchange_adapter, "gateway", None)
            return gw if gw is not None else self._exchange_adapter
        if self._demo_gateway is not None:
            return self._demo_gateway
        raise RuntimeError(
            f"[{slot.slot_id}] Aucune passerelle ou adaptateur OKX DEMO configuré."
        )

    async def get_account_balance_for_slot(self, slot: Slot) -> float:
        """
        Obtient le solde disponible pour le slot en respectant la séparation stricte PAPER / DEMO / LIVE.
        """
        if slot.trading_mode == TradingEnvironment.PAPER:
            if self._paper_engine is None:
                return 0.0
            return float(self._paper_engine.get_available_balance())

        if slot.trading_mode == TradingEnvironment.LIVE:
            raise RuntimeError(
                f"SÉCURITÉ ABORT : [{slot.slot_id}] Lecture de solde LIVE verrouillée."
            )

        if self._exchange_adapter is not None and hasattr(
            self._exchange_adapter, "get_account_snapshot"
        ):
            snap = await self._exchange_adapter.get_account_snapshot(currency="USDT")
            val = (
                snap.available_balance
                if snap.available_balance is not None
                else (snap.currency_equity or snap.total_equity or Decimal("0"))
            )
            return float(val)

        gateway = self.get_gateway_for_slot(slot)
        balance = await gateway.get_account_balance()
        if isinstance(balance, dict):
            value = balance.get(
                "available_balance",
                balance.get("availableBal", balance.get("totalEq", 0)),
            )
            return float(Decimal(str(value or 0)))
        return float(balance)

    # ==========================================================
    # Admission Atomique à Deux Phases (Anti-Race Linearization)
    # ==========================================================

    async def acquire_entry_ticket(self, slot_id: str) -> int | None:
        """
        Phase 1 d'admission : Réserve une entrée pour un slot.
        Vérifie atomiquement sous self._lock :
        - Slot existant et dans un état actif (WAITING_DATA ou RUNNING).
        - Aucune autre entrée déjà en vol (entry_in_flight == False).
        - Quota max_positions non atteint.

        Si admissible :
        - context.entry_in_flight = True
        - context.admission_epoch += 1
        - Retourne context.admission_epoch comme ticket.
        """
        async with self._lock:
            context = self._slots.get(slot_id)
            if context is None:
                return None

            if context.state not in (
                SlotRuntimeState.WAITING_DATA,
                SlotRuntimeState.RUNNING,
            ):
                return None

            if context.entry_in_flight:
                return None

            if context.slot.trading_mode == TradingEnvironment.PAPER:
                if self._paper_engine is not None:
                    if self._paper_engine.count_open_positions_for_slot(slot_id) >= context.config.max_positions:
                        return None
            elif self._position_manager is not None:
                current_positions = self._position_manager.count_for_slot(context.slot)
                if current_positions >= context.config.max_positions:
                    return None
                if self._has_pending_orders_for_slot(context):
                    return None

            context.entry_in_flight = True
            context.admission_epoch += 1
            return context.admission_epoch

    async def commit_entry_ticket(self, slot_id: str, ticket: int) -> bool:
        """
        Phase 2 d'admission (Linearization Point) :
        Valide définitivement l'admission juste avant l'envoi effectif de l'ordre.
        Vérifie atomiquement sous self._lock :
        - context.entry_in_flight est True.
        - context.admission_epoch == ticket (le ticket n'a pas été révoqué par un STOP ou PAUSE).
        - context.state est toujours actif (WAITING_DATA ou RUNNING).

        Si invalide (ex: un STOP a été demandé pendant l'I/O réseau) :
        - Annule l'entrée en vol (entry_in_flight = False).
        - Si le slot est en STOP_PENDING et qu'aucune position n'est ouverte, bascule à STOPPED.
        - Retourne False (l'ordre NE DOIT PAS être envoyé).

        Si valide :
        - Retourne True (l'ordre est formellement autorisé).
        """
        async with self._lock:
            context = self._slots.get(slot_id)
            if context is None:
                return False

            if not context.entry_in_flight or context.admission_epoch != ticket:
                context.entry_in_flight = False
                if context.state == SlotRuntimeState.STOP_PENDING:
                    if not self._has_open_positions_for_slot(context):
                        context.state = SlotRuntimeState.STOPPED
                return False

            if context.state not in (
                SlotRuntimeState.WAITING_DATA,
                SlotRuntimeState.RUNNING,
            ):
                context.entry_in_flight = False
                if context.state == SlotRuntimeState.STOP_PENDING:
                    if not self._has_open_positions_for_slot(context):
                        context.state = SlotRuntimeState.STOPPED
                return False

            return True

    async def release_entry_ticket(self, slot_id: str, *, position_opened: bool = False) -> None:
        """
        Libère le flag entry_in_flight après la fin de la séquence d'ordre.
        Si la position n'a pas été ouverte et que le slot est en STOP_PENDING sans position,
        bascule automatiquement à STOPPED.
        """
        async with self._lock:
            context = self._slots.get(slot_id)
            if context is None:
                return

            context.entry_in_flight = False
            if context.state == SlotRuntimeState.STOP_PENDING:
                has_pos = self._has_open_positions_for_slot(context)
                if not has_pos and not position_opened:
                    context.state = SlotRuntimeState.STOPPED

    def notify_position_closed(self, slot_id: str) -> None:
        """
        Notifie la clôture d'une position pour un slot.
        Si le slot est en STOP_PENDING et qu'il n'y a plus aucune position ouverte
        ni entrée en vol, bascule automatiquement à STOPPED.
        """
        context = self._slots.get(slot_id)
        if context is None:
            return

        if context.state == SlotRuntimeState.STOP_PENDING:
            has_open_pos = self._has_open_positions_for_slot(context)
            has_pending_ord = self._has_pending_orders_for_slot(context)
            if not has_open_pos and not has_pending_ord and not context.entry_in_flight:
                context.state = SlotRuntimeState.STOPPED
                logger.info(
                    f"[{slot_id}] Arrêt gracieux terminé : transition STOP_PENDING -> STOPPED."
                )

    async def on_candle_closed(
        self,
        *,
        event: Any,
        candle_store: Any,
    ) -> None:
        """
        Point d'intégration runtime de gestion des positions déclenché sur bougie confirmée.
        1. Ravitaille le moteur Paper pour les ordres LIMIT PENDING et positions virtuelles.
        2. Filtre et délègue à ExecutionEngine pour les positions réelles DEMO / LIVE.
        """
        if not getattr(event, "is_closed", False):
            return

        event_sym = event.symbol.upper()
        event_tf = event.timeframe.lower()
        mt_str = event.market_type.value if hasattr(event.market_type, "value") else str(event.market_type)
        if mt_str.upper() != "FUTURES":
            return

        # Alimentation filtrée du moteur Paper sur bougie FUTURES confirmée et timeframe pertinent
        if self._paper_engine is not None:
            from risk_management.tp_sl_policy import TpSlPolicySnapshot

            paper_repo = getattr(self._paper_engine, "_repository", None)
            open_paper_by_slot: dict[str, list] = {}
            if paper_repo is not None:
                try:
                    for pos in paper_repo.open_positions(event_sym):
                        open_paper_by_slot.setdefault(pos.slot_id, []).append(pos)
                except Exception:
                    open_paper_by_slot = {}

            eligible_paper_slots: set[str] = set()
            for slot_id, ctx in list(self._slots.items()):
                if ctx.slot.trading_mode != TradingEnvironment.PAPER:
                    continue
                if ctx.state == SlotRuntimeState.ERROR:
                    continue
                if ctx.config.asset_symbol.upper() != event_sym:
                    continue
                relevant_paper_tfs = set(self._paper_monitoring_timeframes(ctx.config))
                for pos in open_paper_by_slot.get(slot_id, ()):
                    pos_policy = TpSlPolicySnapshot.from_json(
                        getattr(pos, "tp_sl_policy_json", None)
                    )
                    if (
                        (pos_policy.enable_break_even or pos_policy.enable_trailing_stop)
                        and pos_policy.stop_loss_monitor_timeframe
                    ):
                        relevant_paper_tfs.add(pos_policy.stop_loss_monitor_timeframe.lower())
                    if pos_policy.enable_dynamic_tp and pos_policy.take_profit_monitor_timeframe:
                        relevant_paper_tfs.add(pos_policy.take_profit_monitor_timeframe.lower())
                if event_tf in relevant_paper_tfs:
                    eligible_paper_slots.add(slot_id)

            if eligible_paper_slots:
                open_ids_before: set[str] = set()
                if paper_repo is not None:
                    try:
                        open_ids_before = {p.id for p in paper_repo.open_positions()}
                    except Exception:
                        open_ids_before = set()

                paper_history_candles = candle_store.get_candles(
                    symbol=event.symbol,
                    timeframe=event.timeframe,
                    market_type=event.market_type,
                )

                try:
                    closed_slot_ids = await self._paper_engine.process_candle(
                        candle=event.candle,
                        symbol=event.symbol,
                        slot_ids=eligible_paper_slots,
                        history_candles=paper_history_candles or None,
                        timeframe=event.timeframe,
                    )
                    for closed_sid in closed_slot_ids or ():
                        self.notify_position_closed(closed_sid)

                    if self._notifications is not None and paper_repo is not None:
                        try:
                            for pos in paper_repo.open_positions():
                                if pos.id not in open_ids_before:
                                    await self._safe_notify_paper(
                                        self._notifications.notify_paper_position_opened(position=pos)
                                    )
                            for closed_sid in closed_slot_ids or ():
                                closed_list = paper_repo.closed_positions(slot_id=closed_sid)
                                for pos in closed_list:
                                    if pos.id in open_ids_before:
                                        await self._safe_notify_paper(
                                            self._notifications.notify_paper_position_closed(position=pos)
                                        )
                        except Exception as notif_exc:
                            logger.warning(f"[PAPER] Erreur notification position : {notif_exc}")
                except Exception as exc:
                    logger.error(
                        f"[PAPER] Erreur lors du process_candle pour {getattr(event, 'symbol', '?')} : {exc}",
                        exc_info=True,
                    )
                    if self._notifications is not None:
                        await self._safe_notify_paper(
                            self._notifications.notify_paper_error(
                                slot_id=",".join(sorted(eligible_paper_slots)),
                                error=str(exc),
                            )
                        )

        if self._execution_engine is None or self._position_manager is None:
            return

        if (
            self._exchange_adapter is not None
            and hasattr(self._execution_engine, "reconcile_okx_pending")
        ):
            try:
                await self._execution_engine.reconcile_okx_pending()
            except Exception as exc:
                logger.error("[OKX] Échec de réconciliation runtime : %s", exc, exc_info=True)

        open_trades = list(self._position_manager.all())
        if not open_trades:
            return

        for trade in open_trades:
            # 1. Vérification du symbole
            if trade.symbol.upper() != event_sym:
                continue

            # 2. Vérification du slot et du contexte
            slot_id = trade.slot.slot_id
            ctx = self._slots.get(slot_id)
            if ctx is None:
                continue

            # 3. Invariant : slots arrêtés / en erreur ne sont pas managés
            if ctx.state in (
                SlotRuntimeState.STOPPED,
                SlotRuntimeState.ERROR,
            ):
                continue

            # 4. Vérification du timeframe pertinent à partir du snapshot figé de la position
            relevant_timeframes: set[str] = set()

            # Timeframe LTF de base du trade
            if trade.timeframe_profile and trade.timeframe_profile.ltf:
                relevant_timeframes.add(trade.timeframe_profile.ltf.lower())

            from risk_management.tp_sl_policy import TpSlPolicySnapshot

            trade_policy = TpSlPolicySnapshot.from_json(
                getattr(trade, "tp_sl_policy_json", None)
            )
            dyn_sl_active = trade_policy.enable_break_even or trade_policy.enable_trailing_stop
            dyn_tp_active = trade_policy.enable_dynamic_tp

            # Timeframe de monitoring Dynamic SL lu exclusivement depuis le snapshot figé du trade
            if dyn_sl_active and trade_policy.stop_loss_monitor_timeframe:
                relevant_timeframes.add(trade_policy.stop_loss_monitor_timeframe.lower())

            # Timeframe de monitoring Dynamic TP lu exclusivement depuis le snapshot figé du trade
            if dyn_tp_active and trade_policy.take_profit_monitor_timeframe:
                relevant_timeframes.add(trade_policy.take_profit_monitor_timeframe.lower())

            if event_tf not in relevant_timeframes:
                continue

            # 5. Récupération des bougies appropriées depuis CandleStore
            candles = candle_store.get_candles(
                symbol=trade.symbol,
                timeframe=event.timeframe,
                market_type=event.market_type,
            )
            if not candles:
                continue

            # 6. Délégation ciblée à ExecutionEngine pour ce trade précis
            await self._execution_engine.manage_positions(
                candles_by_symbol={trade.symbol: candles},
                slot=trade.slot,
                candles=candles,
                trade=trade,
                timeframe=event.timeframe,
            )

    async def on_strategy_evaluated(
        self,
        *,
        slot: Slot,
        slot_config: SlotConfig,
        signal: Signal,
        fut_htf: list,
        fut_ltf: list,
    ) -> None:
        """
        Observe les résultats de stratégie SMC produits par Strategy_1 et notifie Telegram.
        Composant passif : ne recalcule rien, applique l'idempotence via ProgressionTracker.
        """
        slot_id = slot.slot_id

        # Si le signal est sans bias ou en conflit, réinitialiser la progression et purger les pending signals
        if signal.status == SignalStatus.NO_BIAS or signal.spot_bias != signal.futures_bias:
            self._progression_tracker.reset(slot_id)
            self.purge_pending_signals(slot_id)
            return

        mode_val = (
            slot.trading_mode.name
            if hasattr(slot.trading_mode, "name")
            else (slot.trading_mode.value.upper() if hasattr(slot.trading_mode, "value") else str(slot.trading_mode).upper())
        )

        # 1. HTF Bias
        htf_candle_time = fut_htf[-1].time if fut_htf else 0
        is_new_bias, bias = self._progression_tracker.check_htf_bias(
            slot_id=slot_id,
            spot_bias=signal.spot_bias,
            futures_bias=signal.futures_bias,
            candle_time=htf_candle_time,
        )
        if is_new_bias and bias and self._notifications is not None:
            try:
                tf = slot_config.strategy_timeframe_profile.htf if slot_config.strategy_timeframe_profile else "HTF"
                await self._notifications.notify_htf_bias(
                    slot_id=slot_id,
                    mode=mode_val,
                    symbol=slot_config.asset_symbol,
                    bias=bias.value,
                    timeframe=tf,
                )
            except Exception as exc:
                logger.error(f"[{slot_id}] Erreur notification HTF Bias : {exc}")

        # 2. Liquidity Sweep
        is_new_sweep, sweep = self._progression_tracker.check_sweep(
            slot_id=slot_id,
            sweep=signal.sweep,
        )
        if is_new_sweep and sweep and self._notifications is not None:
            try:
                direction_val = sweep.direction.value if hasattr(sweep.direction, "value") else str(sweep.direction)
                await self._notifications.notify_liquidity_sweep(
                    slot_id=slot_id,
                    mode=mode_val,
                    symbol=slot_config.asset_symbol,
                    side=direction_val,
                    swept_price=sweep.swept_price,
                )
            except Exception as exc:
                logger.error(f"[{slot_id}] Erreur notification Sweep : {exc}")

        # 3. MSS
        is_new_mss, mss = self._progression_tracker.check_mss(
            slot_id=slot_id,
            mss=signal.mss,
        )
        if is_new_mss and mss and self._notifications is not None:
            try:
                direction_val = mss.direction.value if hasattr(mss.direction, "value") else str(mss.direction)
                await self._notifications.notify_mss(
                    slot_id=slot_id,
                    mode=mode_val,
                    symbol=slot_config.asset_symbol,
                    bias=direction_val,
                    pivot_price=mss.pivot_price,
                )
            except Exception as exc:
                logger.error(f"[{slot_id}] Erreur notification MSS : {exc}")

        # 4. FVG
        is_new_fvg, fvg = self._progression_tracker.check_fvg(
            slot_id=slot_id,
            fvg=signal.fvg,
        )
        if is_new_fvg and fvg and self._notifications is not None:
            try:
                direction_val = fvg.direction.value if hasattr(fvg.direction, "value") else str(fvg.direction)
                await self._notifications.notify_fvg(
                    slot_id=slot_id,
                    mode=mode_val,
                    symbol=slot_config.asset_symbol,
                    bias=direction_val,
                    lower_price=fvg.lower_price,
                    upper_price=fvg.upper_price,
                )
            except Exception as exc:
                logger.error(f"[{slot_id}] Erreur notification FVG : {exc}")

        # 5. SIGNAL READY (Persistance SQLite WAL non bloquante + notification Telegram éventuelle)
        is_new_ready, trade_plan = self._progression_tracker.check_ready(
            slot_id=slot_id,
            status=signal.status,
            trade_plan=signal.trade_plan,
        )
        if is_new_ready and trade_plan:
            if self._signal_repo is not None:
                try:
                    await self._signal_repo.create(
                        signal=signal,
                        slot_id=slot_id,
                        symbol=slot_config.asset_symbol,
                    )
                except Exception as exc:
                    logger.error(f"[{slot_id}] Erreur persistance SQLite Signal READY : {exc}")

            if self._notifications is not None:
                try:
                    strat_name = slot_config.strategy.name if hasattr(slot_config.strategy, "name") else str(slot_config.strategy)
                    tf_name = slot_config.strategy_timeframe_profile.name if slot_config.strategy_timeframe_profile else ""
                    await self._notifications.notify_signal_ready(
                        slot_id=slot_id,
                        mode=mode_val,
                        symbol=slot_config.asset_symbol,
                        strategy=strat_name,
                        timeframe=tf_name,
                        trade_plan=trade_plan,
                    )
                except Exception as exc:
                    logger.error(f"[{slot_id}] Erreur notification Signal READY : {exc}")

    async def on_trade_opened(self, trade: Any) -> None:
        """
        Notifie l'ouverture effective d'une position et réinitialise le tracker de progression du slot.
        """
        slot = trade.slot
        slot_id = slot.slot_id if hasattr(slot, "slot_id") else str(slot)
        self._progression_tracker.reset(slot_id)

        if self._notifications is not None:
            try:
                await self._notifications.notify_trade_opened(trade=trade)
            except Exception as exc:
                logger.error(f"[{slot_id}] Erreur notification Trade Opened : {exc}")

    async def on_break_even_confirmed(
        self,
        *,
        trade: Any,
        old_sl: float,
        new_sl: float,
        current_price: float | None = None,
    ) -> None:
        """
        Notifie l'activation confirmée du Break-Even après confirmation Exchange et mutation locale.
        """
        if self._notifications is not None:
            try:
                await self._notifications.notify_break_even(
                    trade=trade,
                    old_sl=old_sl,
                    new_sl=new_sl,
                    current_price=current_price,
                )
            except Exception as exc:
                logger.error(f"[{trade.slot.slot_id}] Erreur notification Break-Even : {exc}")

    async def on_trailing_stop_confirmed(
        self,
        *,
        trade: Any,
        old_sl: float,
        new_sl: float,
    ) -> None:
        """
        Notifie le déplacement confirmé du Trailing Stop après confirmation Exchange et mutation locale.
        """
        if self._notifications is not None:
            try:
                await self._notifications.notify_trailing_sl(
                    trade=trade,
                    old_sl=old_sl,
                    new_sl=new_sl,
                )
            except Exception as exc:
                logger.error(f"[{trade.slot.slot_id}] Erreur notification Trailing SL : {exc}")

    async def on_dynamic_tp_confirmed(
        self,
        *,
        trade: Any,
        old_tp: float,
        new_tp: float,
    ) -> None:
        """
        Notifie l'extension confirmée du Dynamic TP après confirmation Exchange et mutation locale.
        """
        if self._notifications is not None:
            try:
                await self._notifications.notify_dynamic_tp(
                    trade=trade,
                    old_tp=old_tp,
                    new_tp=new_tp,
                )
            except Exception as exc:
                logger.error(f"[{trade.slot.slot_id}] Erreur notification Dynamic TP : {exc}")

    async def on_trade_closed(
        self,
        *,
        trade: Any,
        exit_price: float,
        reason: str = "EXIT",
    ) -> None:
        """
        Notifie la fermeture confirmée d'un trade après clôture effective.
        """
        if self._notifications is not None:
            try:
                await self._notifications.notify_trade_closed(
                    trade=trade,
                    exit_price=exit_price,
                    reason=reason,
                )
            except Exception as exc:
                logger.error(f"[{trade.slot.slot_id}] Erreur notification Trade Closed : {exc}")

    async def on_exchange_error(
        self,
        *,
        slot: Any,
        symbol: str,
        side: str,
        action_type: str,
        requested: float | None = None,
        current: float | None = None,
        error: str = "",
    ) -> None:
        """
        Notifie une erreur importante retournée par l'Exchange lors d'une tentative de mise à jour.
        """
        if self._notifications is not None:
            try:
                await self._notifications.notify_exchange_error(
                    slot=slot,
                    symbol=symbol,
                    side=side,
                    action_type=action_type,
                    requested=requested,
                    current=current,
                    error=error,
                )
            except Exception as exc:
                logger.error(f"[{getattr(slot, 'slot_id', str(slot))}] Erreur notification Exchange Error : {exc}")

    async def reconcile_slot_positions(self, slot_id: str) -> bool:
        """
        Réconcilie l'état des positions et des ordres en attente du slot :
        - `PAPER` : strictement isolé sur `PaperExecutionEngine` (aucun appel réseau OKX).
        - `LIVE` : désactivé.
        - `DEMO` : utilise `ExchangeExecutionInterface` (`reconcile_okx_pending`,
          `has_active_order_for_slot`, `get_position`) pour synchroniser les clôtures
          externes (TP/SL exchange, liquidation) et libérer un éventuel état `STOP_PENDING`.
        Retourne True si une position fermée a été synchronisée.
        """
        context = self._slots.get(slot_id)
        if context is None:
            return False

        slot = context.slot

        # 1. Isolation stricte PAPER : zéro appel OKX
        if slot.trading_mode == TradingEnvironment.PAPER:
            if context.state == SlotRuntimeState.STOP_PENDING:
                has_open = self._has_open_positions_for_slot(context)
                has_pend = self._has_pending_orders_for_slot(context)
                if not has_open and not has_pend and not context.entry_in_flight:
                    context.state = SlotRuntimeState.STOPPED
            return False

        # 2. Verrouillage LIVE
        if slot.trading_mode == TradingEnvironment.LIVE:
            logger.warning("[%s] Réconciliation LIVE ignorée (mode LIVE verrouillé).", slot_id)
            return False

        if self._position_manager is None:
            return False

        adapter = self._exchange_adapter
        if adapter is None and self._execution_engine is not None:
            adapter = getattr(self._execution_engine, "exchange_adapter", None)

        # 3. Réconcilier d'abord les éventuels ordres en attente / UNKNOWN du slot
        has_active_sqlite_order = False
        if self._execution_engine is not None and hasattr(
            self._execution_engine, "reconcile_okx_pending"
        ):
            try:
                await self._execution_engine.reconcile_okx_pending()
            except Exception as exc:
                logger.warning("[%s] Échec reconcile_okx_pending : %s", slot_id, exc)

        if adapter is not None and hasattr(adapter, "has_active_order_for_slot"):
            try:
                has_active_sqlite_order = bool(
                    await adapter.has_active_order_for_slot(
                        slot_id=slot_id,
                        inst_id=context.config.asset_symbol,
                    )
                )
            except Exception as exc:
                logger.warning("[%s] Échec lecture ordres actifs SQLite : %s", slot_id, exc)

        open_trades = list(self._position_manager.all_for_slot(slot))
        if not open_trades:
            if (
                context.state == SlotRuntimeState.STOP_PENDING
                and not context.entry_in_flight
                and not has_active_sqlite_order
                and not self._has_pending_orders_for_slot(context)
            ):
                context.state = SlotRuntimeState.STOPPED
            return False

        if adapter is None:
            return False

        from datetime import datetime, timezone

        any_closed = False
        for trade in open_trades:
            symbol = trade.symbol
            side_val = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
            try:
                ex_pos = await adapter.get_position(symbol=symbol, pos_side=side_val)
                is_flat = ex_pos is None or ex_pos.contracts <= Decimal("0")

                if is_flat:
                    logger.info(
                        "[%s][%s] Réconciliation OKX Demo : position fermée détectée côté exchange.",
                        slot_id,
                        symbol,
                    )
                    # Nettoyer d'éventuels algos SL/TP résiduels sans bloquer
                    if hasattr(adapter, "cancel_conditional_orders"):
                        try:
                            await adapter.cancel_conditional_orders(symbol=symbol)
                        except Exception:
                            pass

                    trade.status = TradeStatus.CLOSED
                    trade.closed_at = trade.closed_at or datetime.now(timezone.utc)
                    trade.exit_reason = trade.exit_reason or "EXTERNAL_SYNC"

                    if getattr(trade, "exchange_close_order_id", None) and hasattr(
                        adapter, "get_execution_summary"
                    ):
                        try:
                            summary = await adapter.get_execution_summary(
                                symbol=symbol,
                                order_id=trade.exchange_close_order_id,
                            )
                            if summary.confirmed:
                                if summary.avg_price is not None:
                                    trade.exit_price = summary.avg_price
                                if summary.closed_pnl is not None:
                                    trade.net_pnl = summary.closed_pnl
                                    trade.pnl = summary.closed_pnl
                                    trade.pnl_source = "EXCHANGE_CONFIRMED"
                                if summary.exec_time is not None:
                                    trade.closed_at = summary.exec_time
                        except Exception:
                            pass

                    if self._trade_repo is not None and trade.id is not None:
                        try:
                            await self._trade_repo.update(trade=trade)
                        except Exception:
                            pass
                    self._position_manager.remove(trade)
                    any_closed = True
                else:
                    local_qty = Decimal(str(trade.quantity))
                    if abs(ex_pos.base_quantity - local_qty) > Decimal("0.00000001"):
                        logger.warning(
                            "[%s][%s] Divergence quantité détectée lors de la réconciliation OKX : "
                            "local=%s vs okx=%s (mise à jour locale).",
                            slot_id,
                            symbol,
                            local_qty,
                            ex_pos.base_quantity,
                        )
                        trade.quantity = ex_pos.base_quantity
            except Exception as exc:
                logger.warning(
                    "[%s][%s] Échec de réconciliation OKX Demo : %s",
                    slot_id,
                    symbol,
                    exc,
                )

        if any_closed:
            self.notify_position_closed(slot_id)

        return any_closed

    async def process_signal(
        self,
        *,
        slot: Slot,
        slot_config: SlotConfig,
        signal: Signal,
    ) -> bool:
        """
        Traite un signal READY selon la configuration du slot avec admission atomique à deux phases.

        Retourne True si l'ordre a été exécuté automatiquement (Mode AUTO).
        Retourne False si le signal est rejeté ou mis en attente de validation (Mode MANUAL).
        """
        if signal.status != SignalStatus.READY:
            return False

        # ==========================================================
        # 1. ROUTAGE ÉTANCHE : TRADING ENVIRONMENT PAPER
        # ==========================================================
        if slot.trading_mode == TradingEnvironment.PAPER:
            if slot_config.execution_mode == TradingMode.MANUAL:
                logger.warning(
                    f"[{slot.slot_id}] PAPER + MANUAL non supporté pour cette étape. Signal ignoré."
                )
                return False

            if slot_config.execution_mode == TradingMode.AUTO:
                if self._paper_engine is None:
                    logger.error(
                        f"[{slot.slot_id}] PaperExecutionEngine non configuré dans SlotOrchestrator."
                    )
                    return False

                trade_plan = signal.trade_plan
                if trade_plan is None:
                    return False

                ticket = await self.acquire_entry_ticket(slot.slot_id)
                if ticket is None:
                    return False

                order_submitted = False
                try:
                    strategy_name = (
                        slot_config.strategy.name
                        if hasattr(slot_config.strategy, "name")
                        else str(slot_config.strategy)
                    )
                    source_candle_time = (
                        getattr(signal, "source_candle_time", None)
                        or getattr(trade_plan, "source_candle_time", None)
                        or (signal.fvg.candle_time if signal.fvg else None)
                        or (signal.mss.candle_time if signal.mss else None)
                        or (signal.sweep.candle_time if signal.sweep else None)
                        or 0
                    )
                    idem_key = self._paper_engine.build_idempotency_key(
                        slot_id=slot.slot_id,
                        symbol=slot_config.asset_symbol,
                        strategy=strategy_name,
                        plan=trade_plan,
                        source_candle_time=source_candle_time,
                    )

                    # 1. Anti-doublon (slot_id, symbol) — autorise uniquement le replay idempotent du même setup PENDING
                    if self._paper_engine.has_open_position_or_pending_order(
                        slot_id=slot.slot_id,
                        symbol=slot_config.asset_symbol,
                        idempotency_key=idem_key,
                    ):
                        logger.warning(
                            f"[{slot.slot_id}] Position ou ordre Paper déjà actif sur {slot_config.asset_symbol}."
                        )
                        return False

                    # 2. Quota max_positions par slot
                    if self._paper_engine.count_open_positions_for_slot(slot.slot_id) >= slot_config.max_positions:
                        logger.warning(
                            f"[{slot.slot_id}] Quota max_positions Paper atteint ({slot_config.max_positions})."
                        )
                        return False

                    # 3. Quota max_trades par slot
                    if slot_config.max_trades is not None:
                        executed_trades = self._paper_engine.count_executed_trades_for_slot(slot.slot_id)
                        if executed_trades >= slot_config.max_trades:
                            logger.warning(
                                f"[{slot.slot_id}] Quota max_trades Paper atteint ({executed_trades}/{slot_config.max_trades})."
                            )
                            return False

                    # 4. Solde virtuel disponible du slot (isolé si configuré, sinon compte historique)
                    available_balance = float(self._paper_engine.get_available_balance(slot.slot_id))
                    if available_balance <= 0:
                        logger.warning(
                            f"[{slot.slot_id}] Solde Paper disponible insuffisant : {available_balance} USDT."
                        )
                        return False

                    if self._risk_manager is None:
                        logger.error(
                            f"[{slot.slot_id}] RiskManager non disponible pour le calcul de taille Paper."
                        )
                        return False

                    if not self._risk_manager.validate(trade_plan=trade_plan):
                        logger.warning(
                            f"[{slot.slot_id}] TradePlan invalidé par le RiskManager."
                        )
                        return False

                    try:
                        from paper.fees import PAPER_ENTRY_FEE_RATE, PAPER_EXIT_FEE_RATE
                        from risk_management.dynamic_sizing import compute_sizing_for_slot

                        sizing_res = compute_sizing_for_slot(
                            slot_config=slot_config,
                            trade_plan=trade_plan,
                            available_balance=available_balance,
                            entry_fee_rate=PAPER_ENTRY_FEE_RATE,
                            exit_fee_rate=PAPER_EXIT_FEE_RATE,
                        )
                        if not sizing_res.accepted:
                            logger.warning(
                                f"[{slot.slot_id}] Trade Paper refusé par dynamic_sizing : {sizing_res.rejection_reason}"
                            )
                            return False
                        quantity = sizing_res.quantity
                        applied_leverage = sizing_res.applied_leverage
                    except Exception as exc:
                        logger.warning(
                            f"[{slot.slot_id}] Rejet du dimensionnement Paper : {exc}"
                        )
                        return False

                    committed = await self.commit_entry_ticket(slot.slot_id, ticket)
                    if not committed:
                        return False

                    if self._market_data_provider != "OKX_PYTHON":
                        raise ValueError(
                            f"[{slot.slot_id}] Fournisseur de données non supporté pour l'exécution Paper : "
                            f"{self._market_data_provider!r} (attendu 'OKX_PYTHON')."
                        )
                    exchange_name = "OKX"
                    paper_policy = (
                        slot_config.to_tp_sl_policy_snapshot()
                        if hasattr(slot_config, "to_tp_sl_policy_snapshot")
                        else None
                    )

                    try:
                        order = await self._paper_engine.submit_signal(
                            slot_id=slot.slot_id,
                            symbol=slot_config.asset_symbol,
                            strategy=strategy_name,
                            trade_plan=trade_plan,
                            quantity=Decimal(str(quantity)),
                            leverage=applied_leverage,
                            source_candle_time=source_candle_time,
                            signal_id=signal.id,
                            exchange=exchange_name,
                            market_type="FUTURES",
                            risk_reward=getattr(trade_plan, "reward_risk_ratio", None),
                            tp_sl_policy=paper_policy,
                        )
                        order_submitted = order is not None
                        logger.info(
                            f"[{slot.slot_id}] Ordre virtuel Paper soumis avec succès : "
                            f"{order.side.value} {order.quantity} {order.symbol} @ {order.requested_price}"
                        )
                        if order_submitted and self._notifications is not None:
                            await self._safe_notify_paper(
                                self._notifications.notify_paper_signal(
                                    slot_id=slot.slot_id,
                                    symbol=slot_config.asset_symbol,
                                    strategy=strategy_name,
                                    side=order.side.value,
                                    entry_price=getattr(trade_plan, "entry_price", order.requested_price),
                                    stop_loss=getattr(trade_plan, "stop_loss", None),
                                    take_profit=getattr(trade_plan, "take_profit", None),
                                )
                            )
                            await self._safe_notify_paper(
                                self._notifications.notify_paper_order_created(order=order)
                            )
                        return order_submitted
                    except Exception as exc:
                        logger.error(
                            f"[{slot.slot_id}] Erreur lors de submit_signal sur le Paper Engine : {exc}",
                            exc_info=True,
                        )
                        if self._notifications is not None:
                            await self._safe_notify_paper(
                                self._notifications.notify_paper_error(
                                    slot_id=slot.slot_id,
                                    error=str(exc),
                                )
                            )
                        return False
                finally:
                    has_pos = self._paper_engine.count_open_positions_for_slot(slot.slot_id) > 0
                    await self.release_entry_ticket(slot.slot_id, position_opened=has_pos)

            raise ValueError(
                f"[{slot.slot_id}] TradingMode non supporté : {slot_config.execution_mode}"
            )

        # Contrôle Gate d'exécution AUTO / MANUAL (DEMO / LIVE)
        if slot_config.execution_mode == TradingMode.MANUAL:
            # Mode MANUAL : Vérification préalable de l'état runtime
            ctx = self._slots.get(slot.slot_id)
            if ctx is None or ctx.state not in (
                SlotRuntimeState.WAITING_DATA,
                SlotRuntimeState.RUNNING,
            ):
                return False

            if self._position_manager is not None:
                if self._position_manager.count_for_slot(slot) >= slot_config.max_positions:
                    return False

            # Purge préalable de tout ancien signal en attente pour ce slot
            # et révocation atomique de toute confirmation en cours (admission_epoch += 1)
            self.purge_pending_signals(slot.slot_id)

            pending_id = signal.id if signal.id else f"{slot.slot_id}_{id(signal)}"
            tp = signal.trade_plan
            side_val = tp.side.value if tp and hasattr(tp.side, "value") else (str(tp.side) if tp else "")
            sig = (
                side_val,
                float(tp.entry_price) if tp else 0.0,
                float(tp.stop_loss) if tp else 0.0,
                float(tp.take_profit) if tp else 0.0,
            )
            pending = PendingSignal(
                pending_id=pending_id,
                slot=slot,
                slot_config=slot_config,
                signal=signal,
                setup_signature=sig,
                created_at=time.time(),
            )
            self._pending_signals[pending_id] = pending

            if self._notifications is not None:
                await self._notifications.send_manual_signal_prompt(
                    pending_id=pending_id,
                    slot=slot,
                    slot_config=slot_config,
                    signal=signal,
                )
            return False

        elif slot_config.execution_mode == TradingMode.AUTO:
            ticket = await self.acquire_entry_ticket(slot.slot_id)
            if ticket is None:
                return False
            try:
                account_balance = await self.get_account_balance_for_slot(slot)

                committed = await self.commit_entry_ticket(slot.slot_id, ticket)
                if not committed:
                    return False

                try:
                    executed = await self._execution_engine.execute_signal(
                        slot=slot,
                        slot_config=slot_config,
                        signal=signal,
                        account_balance=account_balance,
                    )
                    return executed
                except CapitalException as exc:
                    if self._notifications is not None:
                        await self._notifications.notify_auto_capital_rejection(
                            slot=slot,
                            exc=exc,
                        )
                        return False
                    raise
            finally:
                pos_count = (
                    self._position_manager.count_for_slot(slot)
                    if self._position_manager is not None
                    else 0
                )
                await self.release_entry_ticket(slot.slot_id, position_opened=(pos_count > 0))

        else:
            raise ValueError(
                f"[{slot.slot_id}] TradingMode d'exécution non reconnu : {slot_config.execution_mode}"
            )

    async def confirm_manual_signal(self, pending_id: str) -> ManualEntryResult | bool:
        """
        Confirme et exécute un signal MANUAL en attente avec révalidation stricte
        et admission à deux phases. Empêche la double exécution grâce à dict.pop().

        Rétro-compatible avec bool : le résultat est évaluable à bool
        (True = position ouverte, False = refusé / introuvable).
        Un ManualEntryResult est retourné chaque fois que le signal a été
        retrouvé (pending trouvé dans la map).
        """
        pending = self._pending_signals.pop(pending_id, None)
        if pending is None:
            return False

        slot = pending.slot if hasattr(pending, "slot") else pending[0]
        slot_config = pending.slot_config if hasattr(pending, "slot_config") else pending[1]
        signal = pending.signal if hasattr(pending, "signal") else pending[2]

        if signal.status != SignalStatus.READY:
            return ManualEntryResult(success=False, rejected=True, message=None)

        ctx = self._slots.get(slot.slot_id)
        if ctx is None or ctx.state not in (
            SlotRuntimeState.RUNNING,
            SlotRuntimeState.WAITING_DATA,
        ):
            logger.warning(
                f"[{slot.slot_id}] Confirmation MANUAL refusée : état runtime inéligible "
                f"({ctx.state if ctx else 'ABSENT'})."
            )
            return ManualEntryResult(success=False, rejected=True, message=None)

        if self._position_manager is not None:
            if self._position_manager.exists(slot=slot, symbol=slot_config.asset_symbol):
                logger.warning(
                    f"[{slot.slot_id}] Confirmation MANUAL refusée : position déjà ouverte sur {slot_config.asset_symbol}."
                )
                return ManualEntryResult(success=False, rejected=True, message=None)
            if self._position_manager.count_for_slot(slot) >= slot_config.max_positions:
                logger.warning(
                    f"[{slot.slot_id}] Confirmation MANUAL refusée : quota max_positions atteint."
                )
                return ManualEntryResult(success=False, rejected=True, message=None)

        trade_plan = signal.trade_plan
        if trade_plan is None:
            return ManualEntryResult(success=False, rejected=True, message=None)

        ticket = await self.acquire_entry_ticket(slot.slot_id)
        if ticket is None:
            return ManualEntryResult(success=False, rejected=True, message=None)

        current_price = None
        if self._price_cache is not None:
            entry = self._price_cache.get_price(
                slot_config.asset_symbol,
                market_type="FUTURES",
                max_age_ms=15_000,
            )
            if entry is None and self._market_data_client is not None:
                await self._market_data_client.request_ticker_refresh(
                    market_type="FUTURES",
                    symbol=slot_config.asset_symbol,
                    timeout=3.0,
                )
                entry = self._price_cache.get_price(
                    slot_config.asset_symbol,
                    market_type="FUTURES",
                    max_age_ms=15_000,
                )
            if entry is not None:
                p = float(entry.last)
                if p > 0 and not math.isnan(p) and not math.isinf(p):
                    current_price = p

        if current_price is None and self._exchange_adapter is not None:
            try:
                pos_snap = await self._exchange_adapter.get_position(symbol=slot_config.asset_symbol)
                if pos_snap is not None and pos_snap.mark_price is not None:
                    p = float(pos_snap.mark_price)
                    if p > 0 and not math.isnan(p) and not math.isinf(p):
                        current_price = p
            except Exception as exc:
                logger.warning(
                    "[%s] Erreur fallback prix mark OKX pour validation MANUAL : %s",
                    slot.slot_id,
                    exc,
                )

        if current_price is None:
            logger.warning(f"[{slot.slot_id}] Confirmation MANUAL refusée : prix actuel indisponible ou non fiable.")
            await self.release_entry_ticket(slot.slot_id, position_opened=False)
            return ManualEntryResult(success=False, rejected=True, message=None)

        sl = float(trade_plan.stop_loss)
        target_tp = float(trade_plan.take_profit)
        side_str = trade_plan.side.value if hasattr(trade_plan.side, "value") else str(trade_plan.side)

        price_valid = False
        if side_str.upper() in ("BUY", "LONG"):
            price_valid = (current_price > sl and current_price < target_tp)
        elif side_str.upper() in ("SELL", "SHORT"):
            price_valid = (current_price < sl and current_price > target_tp)

        if not price_valid:
            logger.warning(
                f"[{slot.slot_id}] Confirmation MANUAL refusée : prix actuel {current_price} "
                f"incompatible avec le TradePlan (side={side_str}, SL={sl}, TP={target_tp})."
            )
            await self.release_entry_ticket(slot.slot_id, position_opened=False)
            return ManualEntryResult(success=False, rejected=True, message=None)

        account_balance: float = 0.0
        try:
            account_balance = await self.get_account_balance_for_slot(slot)
            committed = await self.commit_entry_ticket(slot.slot_id, ticket)
            if not committed:
                logger.warning(
                    f"[{slot.slot_id}] Confirmation MANUAL refusée : admission révoquée ou contexte modifié pendant la validation."
                )
                return ManualEntryResult(success=False, rejected=True, message=None)

            try:
                executed = await self._execution_engine.execute_signal(
                    slot=slot,
                    slot_config=slot_config,
                    signal=signal,
                    account_balance=account_balance,
                )
                return ManualEntryResult(success=bool(executed), rejected=not executed, message=None)
            except CapitalException as exc:
                if self._notifications is not None:
                    msg = await self._notifications.notify_manual_capital_rejection(
                        slot=slot,
                        exc=exc,
                    )
                    return ManualEntryResult(
                        success=False,
                        rejected=True,
                        message=msg,
                    )
                raise
        finally:
            pos_count = (
                self._position_manager.count_for_slot(slot)
                if self._position_manager is not None
                else 0
            )
            await self.release_entry_ticket(slot.slot_id, position_opened=(pos_count > 0))

    async def reject_manual_signal(self, pending_id: str) -> bool:
        """
        Rejette un signal MANUAL en attente sans l'exécuter.
        """
        pending = self._pending_signals.pop(pending_id, None)
        return pending is not None

    async def _safe_notify_paper(self, coro: Any) -> None:
        """Exécute une notification Paper de manière strictement non bloquante."""
        try:
            await coro
        except Exception as exc:
            logger.warning(f"[PAPER] Échec notification Telegram ignoré : {exc}")
