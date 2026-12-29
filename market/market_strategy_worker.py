"""
market/market_strategy_worker.py

Composant d'ingestion et d'évaluation événementiel du flux de marché.
Relie Bybit WebSocket / CandleStore à StrategyEngine et SlotOrchestrator.

Contrats & Invariants :
- Indexation inverse O(1) sur (market_type, symbol, timeframe).
- Mutualisation stricte du warm-up REST par série unique.
- MIN_CANDLES = 11 (dérivé mathématiquement de Strategy_1 : 2 swing highs et 2 swing lows avec window=2).
- Architecture de concurrence supervisée avec asyncio.Queue et arrêt gracieux (zéro tâche orpheline).
- Anti-réentrance per-slot via _evaluating_slots.
- Une bougie HTF met à jour CandleStore mais ne déclenche JAMAIS Strategy_1.
- Seule une bougie LTF confirmée (is_closed=True) déclenche Strategy_1 et uniquement si le slot est RUNNING.
- Respect strict des états du cycle de vie (WAITING_DATA -> RUNNING). Ne réactive JAMAIS un slot PAUSED ou STOPPED.
- Seul un signal SignalStatus.READY est transmis à SlotOrchestrator.process_signal().
- Aucune interaction directe avec ExecutionEngine, Gateways ou OrderManager.
- Cloisonnement strict DEMO / LIVE délégué à SlotOrchestrator.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
from typing import TYPE_CHECKING, Any, Iterable

from core.models.slot import Slot
from core.models.slot_config import SlotConfig
from core.models.timeframe_roles import TimeframeRoleConfig
from core.slot_orchestrator import SlotOrchestrator, SlotRuntimeContext, SlotRuntimeState
from market.candles import Candle, CandleStore
from market.resolver import SlotDataResolver, StrategyDataPayload
from market.subscriptions import MarketCandleEvent, MarketType
from strategy.models import Signal, SignalStatus
from strategy.strategy_engine import StrategyEngine

logger = logging.getLogger(__name__)

# ==========================================================
# Constantes Dérivées Mathématiquement de Strategy_1
# ==========================================================
# 1. find_pivots(window=2) requiert len >= 5 bougies.
# 2. determine_bias() requiert len(highs) >= 2 et len(lows) >= 2.
# 3. Deux swing highs et deux swing lows alternés avec window=2 nécessitent
#    au minimum les indices 2, 4, 6, 8 + 2 bougies de confirmation = indice 10,
#    soit un seuil mathématique strict de 11 bougies.
# 4. Strategy_1 retourne Bias.NEUTRAL (zone invalide) en deçà de 11 bougies.
MIN_CANDLES_HTF: int = 11
MIN_CANDLES_LTF: int = 11
MIN_CANDLES: int = 11


@dataclass(slots=True, frozen=True)
class StrategySettings:
    """Configuration transmise à StrategyEngine."""
    minimum_rr: float = 2.0


def _to_candle(item: Any) -> Candle:
    """
    Normalise une bougie brute issue des gateways REST en instance de Candle.
    Supporte :
    - Candle instance : retournée telle quelle.
    - list / tuple : [openTime (ms), open, high, low, close, volume, ...] (format officiel Bybit gateways).
    - dict : {"time": ..., "open": ..., "high": ..., "low": ..., "close": ..., "volume": ...} ou format Bybit kline.
    """
    if isinstance(item, Candle):
        return item
    if isinstance(item, (list, tuple)):
        return Candle(
            time=int(item[0]),
            open=float(item[1]),
            high=float(item[2]),
            low=float(item[3]),
            close=float(item[4]),
            volume=float(item[5]) if len(item) > 5 else 0.0,
        )
    if isinstance(item, dict):
        t = item.get("time") or item.get("start") or item.get("openTime") or 0
        o = item.get("open", 0.0)
        h = item.get("high", 0.0)
        l = item.get("low", 0.0)
        c = item.get("close", 0.0)
        v = item.get("volume", 0.0)
        return Candle(
            time=int(t),
            open=float(o),
            high=float(h),
            low=float(l),
            close=float(c),
            volume=float(v),
        )
    raise TypeError(f"Type de bougie non supporté : {type(item)} ({item})")


def _canonical_series_key(
    market_type: Any,
    symbol: str,
    timeframe: str,
) -> tuple[str, str, str]:
    """Normalise la clé de série (market_type, symbol, timeframe)."""
    mt_str = market_type.value if hasattr(market_type, "value") else str(market_type)
    return (mt_str.upper(), symbol.upper(), timeframe.lower())


class MarketStrategyWorker:
    """
    Worker central supervisé pour l'alimentation de CandleStore et le déclenchement
    événementiel de StrategyEngine vers SlotOrchestrator.
    """

    def __init__(
        self,
        *,
        candle_store: CandleStore,
        strategy_engine: StrategyEngine,
        orchestrator: SlotOrchestrator,
        spot_gateway: Any | None = None,
        futures_gateway: Any | None = None,
        strategy_settings: Any | None = None,
        min_candles_htf: int = MIN_CANDLES_HTF,
        min_candles_ltf: int = MIN_CANDLES_LTF,
        queue_maxsize: int = 2000,
        resolver: SlotDataResolver | None = None,
        market_data_provider: str = "OKX_PYTHON",
        market_data_client: Any | None = None,
        advanced_cache: Any | None = None,
    ) -> None:
        self._candle_store = candle_store
        self._strategy_engine = strategy_engine
        self._orchestrator = orchestrator
        self._spot_gateway = spot_gateway
        self._futures_gateway = futures_gateway
        self._strategy_settings = strategy_settings or StrategySettings()
        self._min_candles_htf = min_candles_htf
        self._min_candles_ltf = min_candles_ltf
        self._advanced_cache = advanced_cache or getattr(market_data_client, "advanced_cache", None)
        self._resolver = resolver or SlotDataResolver(
            self._candle_store,
            advanced_cache=self._advanced_cache,
        )
        if resolver is not None and self._advanced_cache is not None and hasattr(resolver, "set_advanced_cache"):
            if getattr(resolver, "advanced_cache", None) is None:
                resolver.set_advanced_cache(self._advanced_cache)
        normalized_provider = str(market_data_provider).strip().upper()
        if normalized_provider != "OKX_PYTHON":
            raise ValueError(
                f"Fournisseur de données non supporté pour MarketStrategyWorker : "
                f"{market_data_provider!r} (attendu 'OKX_PYTHON')."
            )
        self._market_data_provider = normalized_provider
        self._market_data_client = market_data_client

        # File d'attente asynchrone des événements de marché
        self._queue: asyncio.Queue[MarketCandleEvent | None] = asyncio.Queue(
            maxsize=queue_maxsize
        )
        self._consumer_task: asyncio.Task | None = None
        self._running: bool = False

        # Index inverse : (market_type, symbol, timeframe) -> set[slot_id]
        self._reverse_index: dict[tuple[str, str, str], set[str]] = {}

        # Anti-réentrance par slot
        self._evaluating_slots: set[str] = set()
        self._eval_lock = asyncio.Lock()

    def set_market_data_client(self, market_data_client: Any) -> None:
        self._market_data_client = market_data_client
        client_adv = getattr(market_data_client, "advanced_cache", None)
        if client_adv is not None and self._advanced_cache is None:
            self.set_advanced_cache(client_adv)

    def set_advanced_cache(self, advanced_cache: Any | None) -> None:
        self._advanced_cache = advanced_cache
        if hasattr(self._resolver, "set_advanced_cache"):
            self._resolver.set_advanced_cache(advanced_cache)

    # ==========================================================
    # Enregistrement & Indexation Inverse
    # ==========================================================

    def register_slot(self, slot: Slot, config: SlotConfig) -> None:
        """
        Indexe les flux requis pour un slot dans le registre inverse.
        Chaque slot souscrit à :
        - (SPOT, symbol, context_tf) et (FUTURES, symbol, context_tf) si rôle context défini
        - (FUTURES, symbol, tf) pour chaque timeframe unique requis par ses rôles
        """
        symbol = config.asset_symbol.upper()
        slot_id = slot.slot_id

        roles_cfg = getattr(config, "timeframe_roles", None)
        if not isinstance(roles_cfg, TimeframeRoleConfig):
            roles_cfg = None
            if hasattr(config, "strategy_timeframe_profile") and config.strategy_timeframe_profile is not None:
                try:
                    roles_cfg = TimeframeRoleConfig.from_legacy_profile(config.strategy_timeframe_profile)
                except Exception:
                    roles_cfg = None

        keys: list[tuple[str, str, str]] = []
        if roles_cfg is not None:
            context_tf = roles_cfg.get("context")
            if context_tf is not None:
                keys.append(("SPOT", symbol, context_tf.lower()))
                keys.append(("FUTURES", symbol, context_tf.lower()))
            for tf in roles_cfg.unique_timeframes:
                f_key = ("FUTURES", symbol, tf.lower())
                if f_key not in keys:
                    keys.append(f_key)
        elif hasattr(config, "strategy_timeframe_profile") and hasattr(config.strategy_timeframe_profile, "htf") and hasattr(config.strategy_timeframe_profile, "ltf"):
            htf = str(config.strategy_timeframe_profile.htf).lower()
            ltf = str(config.strategy_timeframe_profile.ltf).lower()
            keys = [
                ("SPOT", symbol, htf),
                ("FUTURES", symbol, htf),
                ("FUTURES", symbol, ltf),
            ]

        if getattr(config, "dynamic_stop_loss_enabled", False) and getattr(config, "stop_loss_monitor_timeframe", None):
            sl_key = ("FUTURES", symbol, str(config.stop_loss_monitor_timeframe).lower())
            if sl_key not in keys:
                keys.append(sl_key)
        if getattr(config, "dynamic_take_profit_enabled", False) and getattr(config, "take_profit_monitor_timeframe", None):
            tp_key = ("FUTURES", symbol, str(config.take_profit_monitor_timeframe).lower())
            if tp_key not in keys:
                keys.append(tp_key)

        for key in keys:
            if key not in self._reverse_index:
                self._reverse_index[key] = set()
            self._reverse_index[key].add(slot_id)

    def register_slots(self, contexts: Iterable[SlotRuntimeContext]) -> None:
        """Enregistre un ensemble de contextes de slots."""
        for ctx in contexts:
            self.register_slot(ctx.slot, ctx.config)

    def unregister_slot(self, slot_id: str) -> None:
        """Retire un slot du registre inverse."""
        for key in list(self._reverse_index.keys()):
            self._reverse_index[key].discard(slot_id)
            if not self._reverse_index[key]:
                self._reverse_index.pop(key, None)

    def get_reverse_index(self) -> dict[tuple[str, str, str], set[str]]:
        """Retourne une copie de l'index inverse."""
        return {k: set(v) for k, v in self._reverse_index.items()}

    # ==========================================================
    # Warm-up REST Mutualisé
    # ==========================================================

    async def warmup_slots(
        self,
        limit: int = 200,
    ) -> dict[tuple[str, str, str], int]:
        """
        Mutualise le warm-up REST par série unique (market_type, symbol, timeframe).
        Exécute au maximum une seule requête REST par série unique, même si plusieurs
        slots la partagent.
        Met ensuite à jour les états des slots éligibles (WAITING_DATA -> RUNNING).
        Retourne un dictionnaire {clé_série: nb_bougies_chargées}.
        """
        unique_series = sorted(list(self._reverse_index.keys()))
        results: dict[tuple[str, str, str], int] = {}

        logger.info(
            f"[WARMUP] Début du warm-up REST mutualisé pour {len(unique_series)} série(s) unique(s)."
        )

        for market_type_str, symbol, timeframe in unique_series:
            key = (market_type_str, symbol, timeframe)
            raw_candles: list[Any] = []

            try:
                if market_type_str == "SPOT":
                    if self._spot_gateway is not None:
                        raw_candles = await self._spot_gateway.get_candles(
                            symbol=symbol,
                            interval=timeframe,
                            limit=limit,
                        )
                else:
                    if self._futures_gateway is not None:
                        raw_candles = await self._futures_gateway.get_candles(
                            symbol=symbol,
                            interval=timeframe,
                            limit=limit,
                        )

                candles: list[Candle] = [_to_candle(c) for c in (raw_candles or [])]

                self._candle_store.set_candles(
                    symbol=symbol,
                    timeframe=timeframe,
                    market_type=market_type_str,
                    candles=candles,
                )
                results[key] = len(candles)
                logger.info(
                    f"[WARMUP] {market_type_str} {symbol}@{timeframe} : {len(candles)} bougies chargées."
                )
            except Exception as exc:
                logger.error(
                    f"[WARMUP] Erreur lors du chargement de {market_type_str} {symbol}@{timeframe} : {exc}"
                )
                results[key] = 0

        # Vérifier l'état de chaque slot chargé
        loaded_slots = self._orchestrator.get_loaded_slots()
        for slot_id, ctx in loaded_slots.items():
            if ctx.state == SlotRuntimeState.WAITING_DATA:
                self._check_and_update_slot_readiness(ctx)

        return results

    def _check_and_update_slot_readiness(self, ctx: SlotRuntimeContext) -> bool:
        """
        Vérifie si toutes les séries nécessaires au slot sont suffisamment alimentées.
        Si oui et que le slot est en WAITING_DATA, le passe en RUNNING.
        """
        symbol = ctx.config.asset_symbol.upper()
        roles_cfg = getattr(ctx.config, "timeframe_roles", None)
        if isinstance(roles_cfg, TimeframeRoleConfig):
            ctx_tf = roles_cfg.get("context")
            if ctx_tf is not None:
                spot_htf = self._candle_store.get_candles(symbol, ctx_tf, "SPOT")
                fut_htf = self._candle_store.get_candles(symbol, ctx_tf, "FUTURES")
                if len(spot_htf) < self._min_candles_htf or len(fut_htf) < self._min_candles_htf:
                    return False
            else:
                spot_htf, fut_htf = [], []
            for role_name, tf in roles_cfg.roles.items():
                if role_name == "context":
                    continue
                if len(self._candle_store.get_candles(symbol, tf, "FUTURES")) < self._min_candles_ltf:
                    return False
            fut_ltf = self._candle_store.get_candles(symbol, roles_cfg.trigger_timeframe, "FUTURES")
        else:
            spot_htf, fut_htf, fut_ltf = self._candle_store.get_candles_for_slot(ctx.config)
            if (
                len(spot_htf) < self._min_candles_htf
                or len(fut_htf) < self._min_candles_htf
                or len(fut_ltf) < self._min_candles_ltf
            ):
                return False

        if ctx.state == SlotRuntimeState.WAITING_DATA:
            ctx.state = SlotRuntimeState.RUNNING
            logger.info(
                f"[{ctx.slot.slot_id}] Séries de marché complètes "
                f"(Spot HTF: {len(spot_htf)}, Fut HTF: {len(fut_htf)}, Fut LTF: {len(fut_ltf)}). "
                f"Transition WAITING_DATA -> RUNNING."
            )
        return True

    async def reconfigure_slot(
        self,
        slot: Slot,
        config: SlotConfig,
        limit: int = 200,
    ) -> bool:
        """
        Reconfigure à chaud un slot dans le MarketStrategyWorker de façon atomique et ciblée.

        1. Verrouille l'anti-réentrance pour le slot.
        2. Retire l'ancienne configuration du reverse index pour ce slot.
        3. Enregistre la nouvelle configuration dans le reverse index.
        4. Détermine les 3 séries requises : (SPOT, symbol, htf), (FUTURES, symbol, htf), (FUTURES, symbol, ltf).
        5. Vérifie CandleStore : identifie les séries manquantes ou ayant < MIN_CANDLES.
        6. Effectue un warm-up REST CIBLÉ uniquement pour les séries manquantes/insuffisantes.
        7. Effectue le readiness check si le slot est en WAITING_DATA (WAITING_DATA -> RUNNING).
        8. Conserve strictement les protections STOPPED / PAUSED / STOP_PENDING.
        9. Ne passe aucun ordre et ne dépend d'aucune couche externe.
        """
        slot_id = slot.slot_id

        # 1. Protection contre les évaluations concurrentes pendant la reconfiguration
        async with self._eval_lock:
            while slot_id in self._evaluating_slots:
                await asyncio.sleep(0.01)
            self._evaluating_slots.add(slot_id)

        try:
            # 2. Retirer l'ancienne configuration du reverse index et purger les signaux manuels
            self.unregister_slot(slot_id)
            if self._orchestrator is not None and hasattr(self._orchestrator, "purge_pending_signals"):
                self._orchestrator.purge_pending_signals(slot_id)

            # 3. Enregistrer la nouvelle configuration
            self.register_slot(slot, config)

            # 4. Déterminer les séries nécessaires
            symbol = config.asset_symbol.upper()
            roles_cfg = getattr(config, "timeframe_roles", None)
            if not isinstance(roles_cfg, TimeframeRoleConfig):
                roles_cfg = None
                if hasattr(config, "strategy_timeframe_profile") and config.strategy_timeframe_profile is not None:
                    try:
                        roles_cfg = TimeframeRoleConfig.from_legacy_profile(config.strategy_timeframe_profile)
                    except Exception:
                        roles_cfg = None

            required_series: list[tuple[str, str, str, int]] = []
            if roles_cfg is not None:
                context_tf = roles_cfg.get("context")
                if context_tf is not None:
                    required_series.append(("SPOT", symbol, context_tf.lower(), self._min_candles_htf))
                    required_series.append(("FUTURES", symbol, context_tf.lower(), self._min_candles_htf))
                for tf in roles_cfg.unique_timeframes:
                    tf_lower = tf.lower()
                    if not any(s[0] == "FUTURES" and s[1] == symbol and s[2] == tf_lower for s in required_series):
                        required_series.append(("FUTURES", symbol, tf_lower, self._min_candles_ltf))
            elif hasattr(config, "strategy_timeframe_profile") and hasattr(config.strategy_timeframe_profile, "htf") and hasattr(config.strategy_timeframe_profile, "ltf"):
                htf = str(config.strategy_timeframe_profile.htf).lower()
                ltf = str(config.strategy_timeframe_profile.ltf).lower()
                required_series = [
                    ("SPOT", symbol, htf, self._min_candles_htf),
                    ("FUTURES", symbol, htf, self._min_candles_htf),
                    ("FUTURES", symbol, ltf, self._min_candles_ltf),
                ]

            if getattr(config, "dynamic_stop_loss_enabled", False) and getattr(config, "stop_loss_monitor_timeframe", None):
                sl_tf = str(config.stop_loss_monitor_timeframe).lower()
                if not any(s[0] == "FUTURES" and s[1] == symbol and s[2] == sl_tf for s in required_series):
                    required_series.append(("FUTURES", symbol, sl_tf, 1))
            if getattr(config, "dynamic_take_profit_enabled", False) and getattr(config, "take_profit_monitor_timeframe", None):
                tp_tf = str(config.take_profit_monitor_timeframe).lower()
                if not any(s[0] == "FUTURES" and s[1] == symbol and s[2] == tp_tf for s in required_series):
                    required_series.append(("FUTURES", symbol, tp_tf, 1))

            # 5. Identifier les séries manquantes ou insuffisantes dans CandleStore
            missing_series: list[tuple[str, str, str]] = []
            for m_type, sym, tf, min_cnt in required_series:
                existing = self._candle_store.get_candles(sym, tf, m_type)
                if len(existing) < min_cnt:
                    missing_series.append((m_type, sym, tf))

            # 6. Warm-up REST CIBLÉ pour les séries manquantes uniquement
            if missing_series:
                if self._market_data_provider == "OKX_PYTHON":
                    if self._market_data_client is not None:
                        grouped_specs: dict[tuple[str, str], list[str]] = {}
                        for mt_str, sym, tf in missing_series:
                            grouped_specs.setdefault((mt_str, sym), []).append(str(tf).lower())
                        specs_payload = [
                            {"market_type": mt_str, "symbol": sym, "timeframes": tfs}
                            for (mt_str, sym), tfs in grouped_specs.items()
                        ]
                        await self._market_data_client.add_subscriptions(specs_payload)
                        logger.info(
                            f"[{slot_id}] Souscriptions manquantes envoyées à OKX Python : {specs_payload}"
                        )
                else:
                    logger.info(
                        f"[{slot_id}] Warm-up REST ciblé pour {len(missing_series)} série(s) manquante(s) : {missing_series}"
                    )
                    for market_type_str, sym, tf in missing_series:
                        raw_candles: list[Any] = []
                        try:
                            if market_type_str == "SPOT":
                                if self._spot_gateway is not None:
                                    raw_candles = await self._spot_gateway.get_candles(
                                        symbol=sym,
                                        interval=tf,
                                        limit=limit,
                                    )
                            else:
                                if self._futures_gateway is not None:
                                    raw_candles = await self._futures_gateway.get_candles(
                                        symbol=sym,
                                        interval=tf,
                                        limit=limit,
                                    )

                            candles: list[Candle] = [_to_candle(c) for c in (raw_candles or [])]
                            self._candle_store.set_candles(
                                symbol=sym,
                                timeframe=tf,
                                market_type=market_type_str,
                                candles=candles,
                            )
                            logger.info(
                                f"[{slot_id}] {market_type_str} {sym}@{tf} : {len(candles)} bougies chargées."
                            )
                        except Exception as exc:
                            logger.error(
                                f"[{slot_id}] Échec du warm-up REST ciblé pour {market_type_str} {sym}@{tf} : {exc}"
                            )
            else:
                logger.info(
                    f"[{slot_id}] Toutes les séries nécessaires sont déjà présentes dans CandleStore. Aucun warm-up REST requis."
                )

            # 7 & 8. Readiness check si WAITING_DATA (conserve STOPPED / PAUSED / STOP_PENDING)
            ctx = self._orchestrator.get_slot_context(slot_id)
            if ctx is not None:
                if ctx.state == SlotRuntimeState.WAITING_DATA:
                    self._check_and_update_slot_readiness(ctx)
                return ctx.state == SlotRuntimeState.RUNNING

            return False

        finally:
            async with self._eval_lock:
                self._evaluating_slots.discard(slot_id)

    # ==========================================================
    # Cycle de Vie du Worker (Start / Stop)
    # ==========================================================

    async def start(self) -> None:
        """Démarre la tâche de consommation de la file d'attente."""
        if self._running:
            return
        self._running = True
        self._consumer_task = asyncio.create_task(
            self._process_queue(),
            name="MarketStrategyWorker-Consumer",
        )
        logger.info("MarketStrategyWorker démarré avec succès.")

    async def stop(self) -> None:
        """
        Arrêt gracieux du worker.
        Envoie un sentinelle dans la file, attend la fin du consommateur et nettoie la tâche.
        Garantit l'absence de tâche asyncio orpheline.
        """
        if not self._running:
            return
        self._running = False
        logger.info("Arrêt de MarketStrategyWorker demandé...")

        # Envoi de la sentinelle d'arrêt
        try:
            self._queue.put_nowait(None)
        except asyncio.QueueFull:
            pass

        if self._consumer_task is not None:
            try:
                await asyncio.wait_for(self._consumer_task, timeout=3.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self._consumer_task.cancel()
                try:
                    await self._consumer_task
                except asyncio.CancelledError:
                    pass
            self._consumer_task = None

        logger.info("MarketStrategyWorker arrêté proprement.")

    async def enqueue_candle(self, event: MarketCandleEvent) -> None:
        """
        Insère un événement de bougie dans la file d'attente du worker.
        """
        if not self._running:
            return
        await self._queue.put(event)

    # ==========================================================
    # Boucle de Consommation & Traitement Événementiel
    # ==========================================================

    async def _process_queue(self) -> None:
        """Consommateur en tâche de fond pour la file des MarketCandleEvent."""
        while self._running:
            try:
                event = await self._queue.get()
                if event is None:
                    self._queue.task_done()
                    break

                try:
                    await self._handle_event(event)
                except Exception as exc:
                    logger.error(
                        f"[WORKER] Erreur lors du traitement d'un événement : {exc}",
                        exc_info=True,
                    )
                finally:
                    self._queue.task_done()

            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error(f"[WORKER] Erreur inattendue dans _process_queue : {exc}")

    async def _handle_event(self, event: MarketCandleEvent) -> None:
        """
        Traite un événement de bougie :
        1. Alimente CandleStore.
        2. Identifie les slots abonnés via l'index inverse O(1).
        3. Met à jour l'état de complétude (WAITING_DATA -> RUNNING).
        4. Si bougie LTF confirmée et slot RUNNING -> déclenche StrategyEngine.analyze().
        5. Si signal READY -> transmet à SlotOrchestrator.process_signal().
        """
        # 1. Alimentation de CandleStore (déduplication et ordre chronologique garantis)
        self._candle_store.add_candle(
            symbol=event.symbol,
            timeframe=event.timeframe,
            candle=event.candle,
            market_type=event.market_type,
        )

        # Garde de sécurité Lot C1 : toute bougie historique/rejouée (is_backfill_replay=True)
        # alimente uniquement CandleStore et l'état de complétude, sans JAMAIS déclencher
        # la stratégie, la gestion de position, Telegram, le Paper Trading ou l'exécution.
        if event.is_backfill_replay:
            key = _canonical_series_key(event.market_type, event.symbol, event.timeframe)
            for slot_id in list(self._reverse_index.get(key, set())):
                ctx = self._orchestrator.get_slot_context(slot_id) if self._orchestrator is not None else None
                if ctx is not None and ctx.state == SlotRuntimeState.WAITING_DATA:
                    self._check_and_update_slot_readiness(ctx)
            return

        if (
            self._market_data_provider == "OKX_PYTHON"
            and self._market_data_client is not None
            and hasattr(self._market_data_client, "is_series_healthy")
            and not self._market_data_client.is_series_healthy(
                event.market_type, event.symbol, event.timeframe
            )
        ):
            logger.warning(
                "[DATA_GUARD] Série OKX désynchronisée; analyse ignorée pour %s/%s/%s",
                event.market_type,
                event.symbol,
                event.timeframe,
            )
            return

        # Notification runtime de l'orchestrateur pour la gestion des positions sur bougie confirmée
        if event.is_closed and self._orchestrator is not None:
            await self._orchestrator.on_candle_closed(
                event=event,
                candle_store=self._candle_store,
            )

        # 2. Lookup inverse
        key = _canonical_series_key(event.market_type, event.symbol, event.timeframe)
        slot_ids = self._reverse_index.get(key, set())
        if not slot_ids:
            return

        for slot_id in list(slot_ids):
            ctx = self._orchestrator.get_slot_context(slot_id)
            if ctx is None:
                continue

            # Invariant : respecter strictement les états PAUSED, STOP_PENDING, STOPPED, ERROR
            # Ne JAMAIS réactiver ni évaluer un slot dans ces états
            if ctx.state in (
                SlotRuntimeState.PAUSED,
                SlotRuntimeState.STOP_PENDING,
                SlotRuntimeState.STOPPED,
                SlotRuntimeState.ERROR,
            ):
                continue

            # Vérification de complétude si le slot est encore en attente
            if ctx.state == SlotRuntimeState.WAITING_DATA:
                ready = self._check_and_update_slot_readiness(ctx)
                if not ready:
                    continue

            # Invariant : Seule une bougie Futures du trigger_timeframe confirmée déclenche l'évaluation
            mt_str = event.market_type.value if hasattr(event.market_type, "value") else str(event.market_type)
            roles_cfg = getattr(ctx.config, "timeframe_roles", None)
            if isinstance(roles_cfg, TimeframeRoleConfig):
                trigger_tf = roles_cfg.trigger_timeframe.lower()
            elif hasattr(ctx.config, "strategy_timeframe_profile") and hasattr(ctx.config.strategy_timeframe_profile, "ltf") and ctx.config.strategy_timeframe_profile.ltf:
                trigger_tf = str(ctx.config.strategy_timeframe_profile.ltf).lower()
            else:
                trigger_tf = ""

            is_trigger = (
                mt_str.upper() == "FUTURES"
                and event.timeframe.lower() == trigger_tf
            )

            if not is_trigger:
                # Bougie non déclenchante (HTF, intermédiaire, etc.) -> CandleStore mis à jour, mais pas d'évaluation de stratégie
                continue

            if not event.is_closed:
                # Bougie non clôturée (kline.confirm == False) -> pas d'évaluation de stratégie
                continue

            # Invariant : le slot doit être RUNNING pour déclencher l'analyse
            if ctx.state != SlotRuntimeState.RUNNING:
                continue

            # Invariant anti-réentrance par slot
            async with self._eval_lock:
                if slot_id in self._evaluating_slots:
                    logger.warning(
                        f"[{slot_id}] Évaluation déjà en cours pour ce slot, skip réentrance."
                    )
                    continue
                self._evaluating_slots.add(slot_id)

            try:
                await self._evaluate_slot(ctx)
            finally:
                async with self._eval_lock:
                    self._evaluating_slots.discard(slot_id)

    async def _evaluate_slot(self, ctx: SlotRuntimeContext) -> None:
        """
        Évalue la stratégie pour un slot donné et dispatche un signal READY si émis.
        """
        # Vérification défensive de l'état du slot
        if ctx.state != SlotRuntimeState.RUNNING:
            return

        # Résolution du StrategyDataPayload via SlotDataResolver
        payload: StrategyDataPayload | None = None
        try:
            payload = self._resolver.resolve(ctx.config)
        except Exception as exc:
            logger.debug(
                f"[{ctx.slot.slot_id}] Impossible de résoudre le payload via SlotDataResolver : {exc}"
            )
            payload = None

        if payload is not None:
            spot_htf = payload.context_spot
            fut_htf = payload.context_futures
            fut_ltf = payload.entry
            if (
                len(spot_htf) < self._min_candles_htf
                or len(fut_htf) < self._min_candles_htf
                or len(payload.liquidity) < self._min_candles_ltf
                or len(payload.structure) < self._min_candles_ltf
                or len(payload.entry) < self._min_candles_ltf
            ):
                logger.debug(
                    f"[{ctx.slot.slot_id}] Séries insuffisantes pour évaluer la stratégie "
                    f"({len(spot_htf)}, {len(fut_htf)}, {len(payload.entry)})."
                )
                return
        else:
            spot_htf, fut_htf, fut_ltf = self._candle_store.get_candles_for_slot(ctx.config)
            if (
                len(spot_htf) < self._min_candles_htf
                or len(fut_htf) < self._min_candles_htf
                or len(fut_ltf) < self._min_candles_ltf
            ):
                logger.debug(
                    f"[{ctx.slot.slot_id}] Séries insuffisantes pour évaluer la stratégie "
                    f"({len(spot_htf)}, {len(fut_htf)}, {len(fut_ltf)})."
                )
                return
            payload = StrategyDataPayload.from_legacy(
                symbol=ctx.config.asset_symbol,
                spot_htf=spot_htf,
                futures_htf=fut_htf,
                futures_ltf=fut_ltf,
            )

        signal: Signal | None = None
        try:
            try:
                signal = await self._strategy_engine.analyze(
                    symbol=ctx.config.asset_symbol,
                    strategy=ctx.config.strategy,
                    spot_htf=spot_htf,
                    futures_htf=fut_htf,
                    futures_ltf=fut_ltf,
                    settings=self._strategy_settings,
                    payload=payload,
                )
            except TypeError:
                signal = await self._strategy_engine.analyze(
                    symbol=ctx.config.asset_symbol,
                    strategy=ctx.config.strategy,
                    spot_htf=spot_htf,
                    futures_htf=fut_htf,
                    futures_ltf=fut_ltf,
                    settings=self._strategy_settings,
                )
        except Exception as exc:
            # Invariant : une exception de stratégie ne doit jamais crasher le worker
            logger.error(
                f"[{ctx.slot.slot_id}] Exception capturée lors de l'analyse StrategyEngine : {exc}",
                exc_info=True,
            )
        if signal is not None and self._orchestrator is not None and hasattr(self._orchestrator, "on_strategy_evaluated"):
            try:
                await self._orchestrator.on_strategy_evaluated(
                    slot=ctx.slot,
                    slot_config=ctx.config,
                    signal=signal,
                    fut_htf=fut_htf,
                    fut_ltf=fut_ltf,
                )
            except Exception as exc:
                logger.error(
                    f"[{ctx.slot.slot_id}] Erreur lors de on_strategy_evaluated dans SlotOrchestrator : {exc}",
                    exc_info=True,
                )

        # Invariant : seul un signal READY est transmis à SlotOrchestrator
        if signal is None or signal.status != SignalStatus.READY:
            return

        # Invariant : transmission avec le contexte strict du slot ayant généré le signal
        try:
            await self._orchestrator.process_signal(
                slot=ctx.slot,
                slot_config=ctx.config,
                signal=signal,
            )
        except Exception as exc:
            logger.error(
                f"[{ctx.slot.slot_id}] Erreur lors de process_signal dans SlotOrchestrator : {exc}",
                exc_info=True,
            )
