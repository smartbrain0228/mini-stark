"""
risk_management/monitor/timeframe_monitor.py

Gestion des timeframes de surveillance
du Risk Management.

Le monitor est indépendant de la stratégie.

Il peut gérer simultanément :

- 10 configurations Démo ;
- 5 configurations Live ;
- un monitoring Dynamic Stop Loss ;
- un monitoring Dynamic Take Profit ;
- des timeframes différents pour chaque fonction ;
- des configurations totalement indépendantes par slot.

Le monitor ne connaît ni Binance,
ni les décisions de trading,
ni le Stop Loss,
ni le Take Profit.

Il gère uniquement les abonnements
de surveillance.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from core.models.slot import Slot


class MonitorType(str, Enum):
    """
    Identifie le type de surveillance
    demandé par une configuration.
    """

    DYNAMIC_STOP_LOSS = (
        "DYNAMIC_STOP_LOSS"
    )

    DYNAMIC_TAKE_PROFIT = (
        "DYNAMIC_TAKE_PROFIT"
    )


@dataclass(slots=True, frozen=True)
class MonitorConfig:
    """
    Configuration d'une surveillance.

    Un même slot peut posséder plusieurs
    configurations de monitoring.

    Exemple :

        Slot 1
        ├── Dynamic SL → 1m
        └── Dynamic TP → 5m
    """

    slot: Slot

    symbol: str

    timeframe: str

    monitor_type: MonitorType = (
        MonitorType.DYNAMIC_STOP_LOSS
    )


class TimeframeMonitor:
    """
    Registre des timeframes de surveillance.

    Compatible avec :

    - 10 configurations Démo ;
    - 5 configurations Live ;
    - plusieurs surveillances par slot ;
    - Dynamic SL et Dynamic TP indépendants ;
    - un timeframe différent pour chaque surveillance.

    Le monitor reste neutre :
    il ne contient aucune logique métier
    du Stop Loss ou du Take Profit.
    """

    def __init__(self) -> None:

        self._configs: dict[
            tuple[str, MonitorType],
            MonitorConfig,
        ] = {}

    # ==========================================================
    # Gestion des configurations
    # ==========================================================

    def register(
        self,
        config: MonitorConfig,
    ) -> None:
        """
        Enregistre une configuration
        de surveillance.

        Un slot peut avoir simultanément :

        - un monitoring Dynamic SL ;
        - un monitoring Dynamic TP.

        Chaque type possède sa propre entrée.
        """

        key = (
            config.slot.slot_id,
            config.monitor_type,
        )

        self._configs[key] = config

    def update(
        self,
        config: MonitorConfig,
    ) -> None:
        """
        Met à jour une configuration
        de surveillance.
        """

        key = (
            config.slot.slot_id,
            config.monitor_type,
        )

        self._configs[key] = config

    def remove(
        self,
        slot_id: str,
        monitor_type: MonitorType | None = None,
    ) -> None:
        """
        Supprime une configuration.

        Si monitor_type est fourni :
            supprime uniquement ce monitoring.

        Si monitor_type est None :
            supprime tous les monitorings
            du slot.

        Ce comportement conserve la possibilité
        de supprimer complètement un slot.
        """

        if monitor_type is not None:

            self._configs.pop(
                (
                    slot_id,
                    monitor_type,
                ),
                None,
            )

            return

        keys = tuple(
            key
            for key in self._configs
            if key[0] == slot_id
        )

        for key in keys:

            self._configs.pop(
                key,
                None,
            )

    def clear(
        self,
    ) -> None:
        """
        Supprime toutes les configurations.
        """

        self._configs.clear()

    # ==========================================================
    # Recherche
    # ==========================================================

    def get_matching_configs(
        self,
        *,
        symbol: str,
        timeframe: str,
        monitor_type: MonitorType | None = None,
    ) -> tuple[MonitorConfig, ...]:
        """
        Retourne les configurations correspondant
        au symbole et au timeframe.

        Si monitor_type est fourni,
        seuls les abonnements de ce type
        sont retournés.
        """

        return tuple(
            config
            for config in self._configs.values()
            if (
                config.symbol == symbol
                and config.timeframe == timeframe
                and (
                    monitor_type is None
                    or config.monitor_type
                    == monitor_type
                )
            )
        )

    def get_config(
        self,
        slot_id: str,
        monitor_type: MonitorType | None = None,
    ) -> MonitorConfig | None:
        """
        Retourne une configuration
        de surveillance.

        Si monitor_type est fourni :
            retourne exactement ce monitoring.

        Sans monitor_type :
            - retourne l'unique configuration
              si le slot n'en possède qu'une ;
            - privilégie le Dynamic SL pour
              préserver le comportement historique ;
            - sinon retourne le Dynamic TP.

        L'appel historique :

            get_config(slot_id)

        reste donc compatible.
        """

        if monitor_type is not None:

            return self._configs.get(
                (
                    slot_id,
                    monitor_type,
                ),
            )

        configs = tuple(
            config
            for config in self._configs.values()
            if config.slot.slot_id == slot_id
        )

        if not configs:

            return None

        if len(configs) == 1:

            return configs[0]

        return self._configs.get(
            (
                slot_id,
                MonitorType.DYNAMIC_STOP_LOSS,
            ),
        )

    def get_configs(
        self,
        slot_id: str,
    ) -> tuple[MonitorConfig, ...]:
        """
        Retourne toutes les configurations
        de monitoring d'un slot.

        Exemple :

            Slot 1
            ├── Dynamic SL → 1m
            └── Dynamic TP → 5m
        """

        return tuple(
            config
            for config in self._configs.values()
            if config.slot.slot_id == slot_id
        )

    def slots(
        self,
    ) -> tuple[str, ...]:
        """
        Retourne les identifiants des slots
        possédant au moins une configuration.
        """

        return tuple(
            sorted(
                {
                    config.slot.slot_id
                    for config in self._configs.values()
                }
            )
        )

    def configs(
        self,
    ) -> tuple[MonitorConfig, ...]:
        """
        Retourne toutes les configurations
        de monitoring.
        """

        return tuple(
            self._configs.values()
        )