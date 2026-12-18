"""
market/subscriptions.py

Registre logique unifié des abonnements aux flux de marché (Spot & Futures).

Ce module est indépendant de tout transport réseau (WebSocket, REST).
Il détermine de manière déterministe les flux nécessaires à partir des
configurations de slots actives, assure la déduplication stricte des flux,
maintient les références des consommateurs (Strategy HTF/LTF, SL/TP Monitor),
et calcule les deltas de souscription lors des ajouts, retraits et mises à jour.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING

from market.candles import Candle
from core.models.timeframe_roles import TimeframeRoleConfig

if TYPE_CHECKING:
    from core.models.slot import Slot
    from core.models.slot_config import SlotConfig


class MarketType(str, Enum):
    """Type de marché Binance."""

    SPOT = "SPOT"
    FUTURES = "FUTURES"


class ConsumerType(str, Enum):
    """Rôle logique du consommateur de la bougie."""

    STRATEGY_HTF = "STRATEGY_HTF"
    STRATEGY_LTF = "STRATEGY_LTF"
    SL_MONITOR = "SL_MONITOR"
    TP_MONITOR = "TP_MONITOR"


@dataclass(slots=True, frozen=True)
class SubscriptionConsumer:
    """Consommateur individuel rattaché à une souscription."""

    slot_id: str
    consumer_type: ConsumerType


@dataclass(slots=True, frozen=True)
class MarketSubscription:
    """
    Représente un flux de bougies unique sur un marché Binance.
    Identifié de manière déterministe par (market_type, symbol, timeframe).
    """

    market_type: MarketType
    symbol: str
    timeframe: str

    @property
    def stream_name(self) -> str:
        """Nom de stream Binance canonique (ex: btcusdt@kline_1h)."""
        return f"{self.symbol.lower()}@kline_{self.timeframe.lower()}"

    def __str__(self) -> str:
        return f"[{self.market_type.value}] {self.symbol}@{self.timeframe}"


@dataclass(slots=True, frozen=True)
class MarketCandleEvent:
    """
    Événement générique émis par le transport WebSocket (Bybit ou OKX Python)
    lorsqu'une bougie est clôturée (kline.x == True).
    """

    market_type: MarketType
    symbol: str
    timeframe: str
    candle: Candle
    is_closed: bool = True
    is_backfill_replay: bool = False


class MarketSubscriptionRegistry:
    """
    Registre central des abonnements marché.

    Responsabilités :
    1. Agréger les besoins de chaque SlotConfig (Stratégie HTF/LTF, SL Monitor, TP Monitor).
    2. Dédupliquer strictement les flux requis (même symbole/timeframe sur N slots = 1 stream).
    3. Suivre précisément quels consommateurs (slot_id, consumer_type) écoutent chaque stream.
    4. Calculer les deltas (ajouts / suppressions de flux) pour piloter ultérieurement les WebSockets.
    """

    def __init__(self) -> None:
        # Clé : (market_type, symbol_upper, timeframe_lower) -> set[SubscriptionConsumer]
        self._subscriptions: dict[
            tuple[MarketType, str, str],
            set[SubscriptionConsumer],
        ] = {}

        # Clé : slot_id -> set[tuple[MarketType, str, str, ConsumerType]]
        self._slot_entries: dict[
            str,
            set[tuple[MarketType, str, str, ConsumerType]],
        ] = {}

    # ==========================================================
    # Extraction des besoins depuis SlotConfig
    # ==========================================================

    @staticmethod
    def extract_slot_demands(
        slot: Slot,
        config: SlotConfig,
    ) -> list[tuple[MarketSubscription, ConsumerType]]:
        """
        Extrait la liste exhaustive des flux nécessaires pour un slot donné.

        Règles :
        - Stratégie Context -> 1 Spot + 1 Futures (si rôle context présent)
        - Stratégie Timeframes uniques -> 1 Futures par timeframe unique (dédupliqué)
        - Dynamic SL Monitor -> 1 Futures (si activé et timeframe != None)
        - Dynamic TP Monitor -> 1 Futures (si activé et timeframe != None)
        """
        symbol = config.asset_symbol.upper()
        demands: list[tuple[MarketSubscription, ConsumerType]] = []
        seen_strategy_subs: set[tuple[MarketType, str, str]] = set()

        roles_cfg = getattr(config, "timeframe_roles", None)
        if not isinstance(roles_cfg, TimeframeRoleConfig):
            roles_cfg = None
            if hasattr(config, "strategy_timeframe_profile") and config.strategy_timeframe_profile is not None:
                try:
                    roles_cfg = TimeframeRoleConfig.from_legacy_profile(config.strategy_timeframe_profile)
                except Exception:
                    roles_cfg = None

        if roles_cfg is not None:
            # 1. Contexte Spot & Futures si rôle context défini
            context_tf = roles_cfg.get("context")
            if context_tf is not None:
                context_norm = context_tf.lower()
                spot_sub = (MarketType.SPOT, symbol, context_norm)
                seen_strategy_subs.add(spot_sub)
                demands.append((
                    MarketSubscription(
                        market_type=MarketType.SPOT,
                        symbol=symbol,
                        timeframe=context_norm,
                    ),
                    ConsumerType.STRATEGY_HTF,
                ))

                fut_sub = (MarketType.FUTURES, symbol, context_norm)
                seen_strategy_subs.add(fut_sub)
                demands.append((
                    MarketSubscription(
                        market_type=MarketType.FUTURES,
                        symbol=symbol,
                        timeframe=context_norm,
                    ),
                    ConsumerType.STRATEGY_HTF,
                ))

            # 2. Séries Futures pour les timeframes uniques de la stratégie
            for tf in roles_cfg.unique_timeframes:
                tf_norm = tf.lower()
                fut_sub = (MarketType.FUTURES, symbol, tf_norm)
                if fut_sub not in seen_strategy_subs:
                    seen_strategy_subs.add(fut_sub)
                    demands.append((
                        MarketSubscription(
                            market_type=MarketType.FUTURES,
                            symbol=symbol,
                            timeframe=tf_norm,
                        ),
                        ConsumerType.STRATEGY_LTF,
                    ))
        elif hasattr(config, "strategy_timeframe_profile") and config.strategy_timeframe_profile is not None:
            # Fallback legacy direct
            htf_norm = config.strategy_timeframe_profile.htf.lower()
            ltf_norm = config.strategy_timeframe_profile.ltf.lower()
            demands.append((
                MarketSubscription(
                    market_type=MarketType.SPOT,
                    symbol=symbol,
                    timeframe=htf_norm,
                ),
                ConsumerType.STRATEGY_HTF,
            ))
            demands.append((
                MarketSubscription(
                    market_type=MarketType.FUTURES,
                    symbol=symbol,
                    timeframe=htf_norm,
                ),
                ConsumerType.STRATEGY_HTF,
            ))
            demands.append((
                MarketSubscription(
                    market_type=MarketType.FUTURES,
                    symbol=symbol,
                    timeframe=ltf_norm,
                ),
                ConsumerType.STRATEGY_LTF,
            ))

        # 3. Dynamic Stop Loss Monitor (Futures)
        if (
            config.dynamic_stop_loss_enabled
            and config.stop_loss_monitor_timeframe is not None
        ):
            demands.append((
                MarketSubscription(
                    market_type=MarketType.FUTURES,
                    symbol=symbol,
                    timeframe=config.stop_loss_monitor_timeframe.lower(),
                ),
                ConsumerType.SL_MONITOR,
            ))

        # 5. Dynamic Take Profit Monitor (Futures)
        if (
            config.dynamic_take_profit_enabled
            and config.take_profit_monitor_timeframe is not None
        ):
            demands.append((
                MarketSubscription(
                    market_type=MarketType.FUTURES,
                    symbol=symbol,
                    timeframe=config.take_profit_monitor_timeframe.lower(),
                ),
                ConsumerType.TP_MONITOR,
            ))

        return demands

    # ==========================================================
    # Gestion du Cycle de Vie des Slots
    # ==========================================================

    def add_slot(
        self,
        slot: Slot,
        config: SlotConfig,
    ) -> tuple[set[MarketSubscription], set[MarketSubscription]]:
        """
        Enregistre les besoins d'un slot dans le registre.

        Retourne un tuple (subscriptions_ajoutees, subscriptions_retirees).
        """
        # Si le slot existe déjà, traiter comme une mise à jour
        if slot.slot_id in self._slot_entries:
            return self.update_slot(slot, config)

        initial_active_subs = set(self.get_required_subscriptions())

        demands = self.extract_slot_demands(slot, config)
        slot_entries: set[tuple[MarketType, str, str, ConsumerType]] = set()

        for sub, consumer_type in demands:
            key = (sub.market_type, sub.symbol, sub.timeframe)
            if key not in self._subscriptions:
                self._subscriptions[key] = set()

            consumer = SubscriptionConsumer(
                slot_id=slot.slot_id,
                consumer_type=consumer_type,
            )
            self._subscriptions[key].add(consumer)
            slot_entries.add((
                sub.market_type,
                sub.symbol,
                sub.timeframe,
                consumer_type,
            ))

        self._slot_entries[slot.slot_id] = slot_entries

        final_active_subs = set(self.get_required_subscriptions())
        added = final_active_subs - initial_active_subs
        removed = initial_active_subs - final_active_subs
        return added, removed

    def remove_slot(
        self,
        slot_id: str,
    ) -> tuple[set[MarketSubscription], set[MarketSubscription]]:
        """
        Retire toutes les souscriptions associées à un slot.
        Ne supprime les flux globaux que si aucun autre slot ne les utilise.

        Retourne un tuple (subscriptions_ajoutees, subscriptions_retirees).
        """
        if slot_id not in self._slot_entries:
            return set(), set()

        initial_active_subs = set(self.get_required_subscriptions())

        entries = self._slot_entries.pop(slot_id)
        for market_type, symbol, timeframe, consumer_type in entries:
            key = (market_type, symbol, timeframe)
            if key in self._subscriptions:
                consumer = SubscriptionConsumer(
                    slot_id=slot_id,
                    consumer_type=consumer_type,
                )
                self._subscriptions[key].discard(consumer)
                # Si plus aucun consommateur n'écoute cette subscription, la purger
                if not self._subscriptions[key]:
                    self._subscriptions.pop(key, None)

        final_active_subs = set(self.get_required_subscriptions())
        added = final_active_subs - initial_active_subs
        removed = initial_active_subs - final_active_subs
        return added, removed

    def update_slot(
        self,
        slot: Slot,
        config: SlotConfig,
    ) -> tuple[set[MarketSubscription], set[MarketSubscription]]:
        """
        Met à jour les souscriptions d'un slot existant.

        Calcule le delta exact entre les flux précédemment nécessaires
        et les nouveaux flux.
        """
        initial_active_subs = set(self.get_required_subscriptions())

        # Nettoyage des anciennes entrées du slot sans purger les autres slots
        if slot.slot_id in self._slot_entries:
            old_entries = self._slot_entries.pop(slot.slot_id)
            for market_type, symbol, timeframe, consumer_type in old_entries:
                key = (market_type, symbol, timeframe)
                if key in self._subscriptions:
                    consumer = SubscriptionConsumer(
                        slot_id=slot.slot_id,
                        consumer_type=consumer_type,
                    )
                    self._subscriptions[key].discard(consumer)
                    if not self._subscriptions[key]:
                        self._subscriptions.pop(key, None)

        # Enregistrement des nouvelles demandes
        demands = self.extract_slot_demands(slot, config)
        slot_entries: set[tuple[MarketType, str, str, ConsumerType]] = set()

        for sub, consumer_type in demands:
            key = (sub.market_type, sub.symbol, sub.timeframe)
            if key not in self._subscriptions:
                self._subscriptions[key] = set()

            consumer = SubscriptionConsumer(
                slot_id=slot.slot_id,
                consumer_type=consumer_type,
            )
            self._subscriptions[key].add(consumer)
            slot_entries.add((
                sub.market_type,
                sub.symbol,
                sub.timeframe,
                consumer_type,
            ))

        self._slot_entries[slot.slot_id] = slot_entries

        final_active_subs = set(self.get_required_subscriptions())
        added = final_active_subs - initial_active_subs
        removed = initial_active_subs - final_active_subs
        return added, removed

    # ==========================================================
    # Consultations et Requêtes
    # ==========================================================

    def get_required_subscriptions(
        self,
        market_type: MarketType | None = None,
    ) -> tuple[MarketSubscription, ...]:
        """
        Retourne l'union dédupliquée de tous les abonnements actuellement requis.
        """
        subs: list[MarketSubscription] = []
        for (m_type, symbol, tf), consumers in self._subscriptions.items():
            if consumers and (market_type is None or m_type == market_type):
                subs.append(
                    MarketSubscription(
                        market_type=m_type,
                        symbol=symbol,
                        timeframe=tf,
                    )
                )
        return tuple(
            sorted(
                subs,
                key=lambda s: (s.market_type.value, s.symbol, s.timeframe),
            )
        )

    def get_spot_subscriptions(self) -> tuple[MarketSubscription, ...]:
        """Retourne tous les abonnements Spot requis."""
        return self.get_required_subscriptions(MarketType.SPOT)

    def get_futures_subscriptions(self) -> tuple[MarketSubscription, ...]:
        """Retourne tous les abonnements Futures requis."""
        return self.get_required_subscriptions(MarketType.FUTURES)

    def get_subscribers(
        self,
        subscription: MarketSubscription,
    ) -> tuple[SubscriptionConsumer, ...]:
        """
        Retourne tous les consommateurs associés à une souscription donnée.
        """
        key = (
            subscription.market_type,
            subscription.symbol.upper(),
            subscription.timeframe.lower(),
        )
        consumers = self._subscriptions.get(key, set())
        return tuple(
            sorted(
                consumers,
                key=lambda c: (c.slot_id, c.consumer_type.value),
            )
        )

    def get_consumers_for_stream(
        self,
        market_type: MarketType,
        symbol: str,
        timeframe: str,
    ) -> tuple[SubscriptionConsumer, ...]:
        """
        Retourne les consommateurs pour un triplet (market_type, symbol, timeframe).
        """
        key = (market_type, symbol.upper(), timeframe.lower())
        consumers = self._subscriptions.get(key, set())
        return tuple(
            sorted(
                consumers,
                key=lambda c: (c.slot_id, c.consumer_type.value),
            )
        )

    def get_stream_names(
        self,
        market_type: MarketType = MarketType.FUTURES,
    ) -> tuple[str, ...]:
        """
        Retourne la liste triée des noms de streams uniques pour un marché.
        Ex: ('btcusdt@kline_1h', 'btcusdt@kline_5m')
        """
        subs = self.get_required_subscriptions(market_type)
        return tuple(sorted({s.stream_name for s in subs}))

    def get_slot_subscriptions(
        self,
        slot_id: str,
    ) -> tuple[MarketSubscription, ...]:
        """
        Retourne les souscriptions uniques utilisées par un slot spécifique.
        """
        entries = self._slot_entries.get(slot_id, set())
        unique_subs = {
            MarketSubscription(
                market_type=m_type,
                symbol=sym,
                timeframe=tf,
            )
            for m_type, sym, tf, _ in entries
        }
        return tuple(
            sorted(
                unique_subs,
                key=lambda s: (s.market_type.value, s.symbol, s.timeframe),
            )
        )

    def has_subscription(
        self,
        market_type: MarketType,
        symbol: str,
        timeframe: str,
    ) -> bool:
        """Vérifie si une souscription est actuellement demandée."""
        key = (market_type, symbol.upper(), timeframe.lower())
        return bool(self._subscriptions.get(key))

    def slots(self) -> tuple[str, ...]:
        """Retourne les identifiants de tous les slots enregistrés."""
        return tuple(sorted(self._slot_entries.keys()))

    def clear(self) -> None:
        """Réinitialise complètement le registre."""
        self._subscriptions.clear()
        self._slot_entries.clear()
