"""
market/resolver.py

Couche de résolution des données de marché pour les stratégies et les slots.
Assure la liaison entre CandleStore, SlotConfig et StrategyDefinition.

Invariants stricts :
1. Le resolver ne calcule AUCUN indicateur, ne calcule aucun SMC, et n'appelle pas ITC.
2. Le CandleStore reste la source de vérité unique et n'est JAMAIS muté par le resolver.
3. Si deux rôles partagent le même timeframe, ils pointent vers la même référence
   de série en mémoire (zéro copie inutile).
4. Le rôle 'context' résout à la fois Spot et Futures pour le filtre de biais macro.
5. Les rôles opérationnels (liquidity, structure, entry) résolvent Futures par défaut.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from market.candles import Candle, CandleStore
from market.subscriptions import MarketType
from core.models.timeframe_roles import TimeframeRoleConfig

if TYPE_CHECKING:
    from core.models.slot_config import SlotConfig
    from strategy.definitions import StrategyDefinition


@dataclass(slots=True, frozen=True)
class RoleMarketDemand:
    """
    Exigence de flux pour un rôle donné associant marché, symbole et timeframe.
    """

    role: str
    market_type: MarketType
    timeframe: str


@dataclass(slots=True)
class StrategyDataPayload:
    """
    Conteneur de transport résolu fournissant à une stratégie les séries
    de bougies correspondant à ses rôles sémantiques.
    """

    symbol: str
    _series_by_role: dict[str, list[Candle]] = field(default_factory=dict)
    _timeframes_by_role: dict[str, str] = field(default_factory=dict)
    open_interest: Any | None = None
    funding_rate: Any | None = None
    recent_liquidations: tuple[Any, ...] = ()

    # ==========================================================
    # Accesseurs Rapides Spécifiques
    # ==========================================================

    @property
    def context_spot(self) -> list[Candle]:
        """Série de bougies Spot pour le rôle de contexte (HTF)."""
        return self._series_by_role.get("context_spot", [])

    @property
    def context_futures(self) -> list[Candle]:
        """Série de bougies Futures pour le rôle de contexte (HTF)."""
        return self._series_by_role.get("context_futures", [])

    @property
    def liquidity(self) -> list[Candle]:
        """Série de bougies pour le rôle de liquidité / sweep."""
        return self._series_by_role.get("liquidity", [])

    @property
    def structure(self) -> list[Candle]:
        """Série de bougies pour le rôle de structure / MSS."""
        return self._series_by_role.get("structure", [])

    @property
    def entry(self) -> list[Candle]:
        """Série de bougies pour le rôle d'entrée / trigger FVG."""
        return self._series_by_role.get("entry", [])

    # ==========================================================
    # Accesseurs Génériques par Nom de Rôle
    # ==========================================================

    def get_series(self, role: str) -> list[Candle]:
        """
        Retourne la série de bougies associée au rôle demandé.

        Raises:
            KeyError: si la série n'est pas disponible pour ce rôle.
        """
        role_norm = role.strip().lower()
        if role_norm not in self._series_by_role:
            raise KeyError(
                f"Série introuvable pour le rôle '{role}'. Rôles disponibles : {list(self._series_by_role.keys())}"
            )
        return self._series_by_role[role_norm]

    def get_timeframe(self, role: str) -> str:
        """
        Retourne le timeframe configuré pour le rôle demandé.

        Raises:
            KeyError: si le rôle n'a pas de timeframe enregistré.
        """
        role_norm = role.strip().lower()
        if role_norm not in self._timeframes_by_role:
            raise KeyError(
                f"Timeframe introuvable pour le rôle '{role}'. Rôles connus : {list(self._timeframes_by_role.keys())}"
            )
        return self._timeframes_by_role[role_norm]

    def has_role(self, role: str) -> bool:
        """Vérifie si une série existe pour ce rôle."""
        return role.strip().lower() in self._series_by_role

    def available_roles(self) -> tuple[str, ...]:
        """Retourne la liste des rôles résolus dans ce payload."""
        return tuple(sorted(self._series_by_role.keys()))

    @classmethod
    def from_legacy(
        cls,
        *,
        symbol: str,
        spot_htf: list[Candle],
        futures_htf: list[Candle],
        futures_ltf: list[Candle],
        htf_timeframe: str = "1h",
        ltf_timeframe: str = "5m",
    ) -> StrategyDataPayload:
        """
        Construit un StrategyDataPayload à partir des 3 séries legacy (Spot HTF, Futures HTF, Futures LTF).
        Mappe :
        - context_spot -> spot_htf
        - context_futures -> futures_htf
        - context -> futures_htf
        - liquidity -> futures_ltf
        - structure -> futures_ltf
        - entry -> futures_ltf
        """
        return cls(
            symbol=symbol.upper(),
            _series_by_role={
                "context_spot": spot_htf,
                "context_futures": futures_htf,
                "context": futures_htf,
                "liquidity": futures_ltf,
                "structure": futures_ltf,
                "entry": futures_ltf,
            },
            _timeframes_by_role={
                "context": htf_timeframe.lower(),
                "liquidity": ltf_timeframe.lower(),
                "structure": ltf_timeframe.lower(),
                "entry": ltf_timeframe.lower(),
            },
        )

    @classmethod
    def create(
        cls,
        *,
        symbol: str,
        context_spot: list[Candle],
        context_futures: list[Candle],
        liquidity: list[Candle],
        structure: list[Candle],
        entry: list[Candle],
        timeframes: dict[str, str] | None = None,
    ) -> StrategyDataPayload:
        """
        Construit un StrategyDataPayload à partir de séries explicites par rôle.
        """
        return cls(
            symbol=symbol.upper(),
            _series_by_role={
                "context_spot": context_spot,
                "context_futures": context_futures,
                "context": context_futures,
                "liquidity": liquidity,
                "structure": structure,
                "entry": entry,
            },
            _timeframes_by_role=dict(timeframes or {}),
        )


class SlotDataResolver:
    """
    Résolveur de données de marché pour les stratégies.
    Extrait les séries nécessaires depuis CandleStore (et les métriques avancées
    depuis AdvancedMarketCache lorsqu'il est connecté) en fonction du SlotConfig.
    """

    def __init__(
        self,
        candle_store: CandleStore,
        advanced_cache: Any | None = None,
    ) -> None:
        self._candle_store = candle_store
        self._advanced_cache = advanced_cache

    @property
    def advanced_cache(self) -> Any | None:
        return self._advanced_cache

    def set_advanced_cache(self, advanced_cache: Any | None) -> None:
        self._advanced_cache = advanced_cache

    def resolve(
        self,
        slot_config: SlotConfig,
        strategy_def: StrategyDefinition | None = None,
    ) -> StrategyDataPayload:
        """
        Résout le payload complet de données pour un SlotConfig donné.

        Raises:
            ValueError: si les configurations de timeframes sont manquantes ou si des rôles requis manquent.
        """
        # 1. Résolution de la configuration des rôles temporels
        roles_cfg = getattr(slot_config, "timeframe_roles", None)
        if not isinstance(roles_cfg, TimeframeRoleConfig):
            legacy_profile = getattr(slot_config, "strategy_timeframe_profile", None)
            if legacy_profile is not None:
                try:
                    roles_cfg = TimeframeRoleConfig.from_legacy_profile(legacy_profile)
                except Exception:
                    roles_cfg = None
            else:
                roles_cfg = None

        if roles_cfg is None:
            raise ValueError(
                "Le SlotConfig ne possède ni timeframe_roles valide ni strategy_timeframe_profile."
            )

        # 2. Validation contre la définition de stratégie si fournie
        if strategy_def is not None:
            for req_role in strategy_def.required_roles:
                if not roles_cfg.has_role(req_role):
                    raise ValueError(
                        f"Rôle obligatoire '{req_role}' manquant pour la stratégie '{strategy_def.code}'."
                    )

        symbol = slot_config.asset_symbol.upper()
        series_by_role: dict[str, list[Candle]] = {}
        timeframes_by_role: dict[str, str] = {}

        # 3. Extraction depuis CandleStore
        for role, tf in roles_cfg.roles.items():
            timeframes_by_role[role] = tf

            if role == "context":
                # Contexte Spot pour alignement macro
                spot_series = self._candle_store.get_candles(
                    symbol=symbol,
                    timeframe=tf,
                    market_type=MarketType.SPOT,
                )
                # Contexte Futures pour biais Futures et targets
                fut_series = self._candle_store.get_candles(
                    symbol=symbol,
                    timeframe=tf,
                    market_type=MarketType.FUTURES,
                )
                series_by_role["context_spot"] = spot_series
                series_by_role["context_futures"] = fut_series
                series_by_role["context"] = fut_series
            else:
                # Rôles opérationnels (liquidity, structure, entry, etc.) sur Futures
                fut_series = self._candle_store.get_candles(
                    symbol=symbol,
                    timeframe=tf,
                    market_type=MarketType.FUTURES,
                )
                series_by_role[role] = fut_series

        oi_entry: Any | None = None
        fr_entry: Any | None = None
        liq_entries: tuple[Any, ...] = ()
        if self._advanced_cache is not None:
            oi_entry = self._advanced_cache.get_open_interest(symbol, "FUTURES")
            fr_entry = self._advanced_cache.get_funding_rate(symbol, "FUTURES")
            liq_entries = tuple(self._advanced_cache.get_recent_liquidations(symbol, "FUTURES"))

        return StrategyDataPayload(
            symbol=symbol,
            _series_by_role=series_by_role,
            _timeframes_by_role=timeframes_by_role,
            open_interest=oi_entry,
            funding_rate=fr_entry,
            recent_liquidations=liq_entries,
        )
