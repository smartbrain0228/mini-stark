from __future__ import annotations

import asyncio
from typing import Any

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import (
    Strategy,
    get_strategy,
)
from config.timeframe_profiles import (
    ID_TO_MONITOR_TIMEFRAME,
    MONITOR_TIMEFRAME_TO_ID,
    MONITOR_TIMEFRAMES,
    TimeframeProfile,
    get_profile,
)

from core.models.slot import Slot
from core.models.slot_config import SlotConfig

from storage.supabase import SUPABASE


class SlotConfigRepository:
    """
    Responsable du stockage
    des configurations des slots.

    Le repository assure uniquement
    la persistance et la reconstruction
    des SlotConfig.

    Il ne contient aucune logique Telegram,
    aucune logique de monitoring et aucune
    logique de trading.

    Il ne duplique aucune validation métier
    de SlotConfig : celle-ci reste seule
    responsable de ses invariants.
    """

    def __init__(
        self,
    ) -> None:

        self._table = "slot_configs"

    # ==========================================================
    # Sérialisation → Supabase
    # ==========================================================

    def _to_record(
        self,
        *,
        slot: Slot,
        config: SlotConfig,
    ) -> dict[str, Any]:
        """
        Convertit une configuration de slot vers un enregistrement
        Supabase sérialisable.

        N'utilise PAS asdict(config) aveuglément :
        - Strategy → strategy_code (Strategy.code)
        - TimeframeProfile → ID entier (None reste None)
        - Monitor timeframes (str) → ID entier via MONITOR_TIMEFRAME_TO_ID
        - Enum TradingMode/RiskType → .value (str)
        - Toutes les valeurs numériques sont conservées en l'état.
        """

        record: dict[str, Any] = {}

        record["slot_id"] = slot.slot_id

        record["asset_symbol"] = config.asset_symbol

        record["strategy_code"] = config.strategy.code

        record["strategy_timeframe_profile_id"] = (
            config.strategy_timeframe_profile.id
        )

        record["execution_mode"] = config.execution_mode.value

        record["capital_max"] = config.capital_max

        record["risk_type"] = config.risk_type.value

        record["risk_max"] = config.risk_max

        record["leverage_max"] = config.leverage_max

        record["max_positions"] = config.max_positions

        record["dynamic_stop_loss_enabled"] = (
            config.dynamic_stop_loss_enabled
        )

        record["stop_loss_monitor_timeframe"] = (
            MONITOR_TIMEFRAME_TO_ID.get(
                config.stop_loss_monitor_timeframe.lower()
            )
            if config.stop_loss_monitor_timeframe is not None
            else None
        )

        record["dynamic_take_profit_enabled"] = (
            config.dynamic_take_profit_enabled
        )

        record["take_profit_monitor_timeframe"] = (
            MONITOR_TIMEFRAME_TO_ID.get(
                config.take_profit_monitor_timeframe.lower()
            )
            if config.take_profit_monitor_timeframe is not None
            else None
        )

        return record

    # ==========================================================
    # Désérialisation ← Supabase
    # ==========================================================

    def _from_record(
        self,
        record: dict[str, Any],
    ) -> SlotConfig:
        """
        Reconstruit une SlotConfig depuis un enregistrement Supabase.

        Garanties :
        1. Le record original n'est JAMAIS muté (copie défensive).
        2. slot_id est retiré de la copie (il appartient à Slot, pas
           à SlotConfig).
        3. Tous les scalaires sont convertis vers les types canoniques :
           Strategy, TimeframeProfile, TradingMode, RiskType, timeframes unitaires.
        4. SlotConfig est construit avec des paramètres nommés
           explicites, pas **data.
        5. Aucune validation métier n'est dupliquée : SlotConfig
           reste responsable de ses invariants.
        """

        data: dict[str, Any] = dict(record)

        data.pop("slot_id", None)

        strategy_code: str = data["strategy_code"]

        try:
            strategy: Strategy = get_strategy(strategy_code)
        except KeyError as exc:
            raise ValueError(
                f"strategy_code inconnu en base : {strategy_code!r}"
            ) from exc

        strategy_tf_id = data["strategy_timeframe_profile_id"]
        try:
            strategy_timeframe_profile: TimeframeProfile = get_profile(
                int(strategy_tf_id),
            )
        except KeyError as exc:
            raise ValueError(
                "strategy_timeframe_profile_id inconnu en base : "
                f"{strategy_tf_id!r}"
            ) from exc

        execution_mode: TradingMode = TradingMode(
            data["execution_mode"],
        )

        risk_type: RiskType = RiskType(data["risk_type"])

        sl_tf_raw = data.get("stop_loss_monitor_timeframe")
        stop_loss_monitor_timeframe: str | None = None
        if sl_tf_raw is not None:
            if isinstance(sl_tf_raw, str) and sl_tf_raw.lower() in MONITOR_TIMEFRAMES:
                stop_loss_monitor_timeframe = sl_tf_raw.lower()
            else:
                try:
                    tf_id = int(sl_tf_raw)
                    stop_loss_monitor_timeframe = ID_TO_MONITOR_TIMEFRAME.get(tf_id)
                except (ValueError, TypeError):
                    stop_loss_monitor_timeframe = None

        tp_tf_raw = data.get("take_profit_monitor_timeframe")
        take_profit_monitor_timeframe: str | None = None
        if tp_tf_raw is not None:
            if isinstance(tp_tf_raw, str) and tp_tf_raw.lower() in MONITOR_TIMEFRAMES:
                take_profit_monitor_timeframe = tp_tf_raw.lower()
            else:
                try:
                    tf_id = int(tp_tf_raw)
                    take_profit_monitor_timeframe = ID_TO_MONITOR_TIMEFRAME.get(tf_id)
                except (ValueError, TypeError):
                    take_profit_monitor_timeframe = None

        max_trades_raw = data.get("max_trades")
        max_trades: int | None = int(max_trades_raw) if max_trades_raw is not None else None

        return SlotConfig(
            asset_symbol=data["asset_symbol"],
            strategy=strategy,
            strategy_timeframe_profile=strategy_timeframe_profile,
            execution_mode=execution_mode,
            capital_max=float(data["capital_max"]),
            risk_type=risk_type,
            risk_max=float(data["risk_max"]),
            leverage_max=int(data["leverage_max"]),
            max_positions=int(data["max_positions"]),
            max_trades=max_trades,
            dynamic_stop_loss_enabled=bool(
                data["dynamic_stop_loss_enabled"],
            ),
            stop_loss_monitor_timeframe=stop_loss_monitor_timeframe,
            dynamic_take_profit_enabled=bool(
                data["dynamic_take_profit_enabled"],
            ),
            take_profit_monitor_timeframe=take_profit_monitor_timeframe,
        )

    # ==========================================================
    # CRUD
    # ==========================================================

    async def create(
        self,
        *,
        slot: Slot,
        config: SlotConfig,
    ) -> None:
        """
        Enregistre une nouvelle configuration de slot.
        """

        try:

            (
                SUPABASE.client
                .table(self._table)
                .insert(
                    self._to_record(
                        slot=slot,
                        config=config,
                    ),
                )
                .execute()
            )

        except Exception as exc:

            raise RuntimeError(
                "Impossible d'enregistrer la configuration du slot."
            ) from exc

    async def update(
        self,
        *,
        slot: Slot,
        config: SlotConfig,
    ) -> None:
        """
        Met à jour la configuration d'un slot.
        """

        try:

            (
                SUPABASE.client
                .table(self._table)
                .update(
                    self._to_record(
                        slot=slot,
                        config=config,
                    ),
                )
                .eq(
                    "slot_id",
                    slot.slot_id,
                )
                .execute()
            )

        except Exception as exc:

            raise RuntimeError(
                "Impossible de mettre à jour la configuration du slot."
            ) from exc

    async def get(
        self,
        *,
        slot: Slot,
    ) -> SlotConfig | None:
        """
        Retourne la configuration d'un slot, ou None si absente.
        """
        def _fetch():
            return (
                SUPABASE.client
                .table(self._table)
                .select("*")
                .eq(
                    "slot_id",
                    slot.slot_id,
                )
                .maybe_single()
                .execute()
            )

        last_exc = None
        for attempt in range(3):
            try:
                result = await asyncio.to_thread(_fetch)
                break
            except Exception as exc:
                last_exc = exc
                await asyncio.sleep(0.2 * (attempt + 1))
        else:
            raise RuntimeError(
                "Impossible de récupérer la configuration du slot."
            ) from last_exc

        if result is None or not result.data:
            return None

        return self._from_record(
            result.data,
        )

    async def delete(
        self,
        *,
        slot: Slot,
    ) -> None:
        """
        Supprime la configuration d'un slot.
        """

        try:

            (
                SUPABASE.client
                .table(self._table)
                .delete()
                .eq(
                    "slot_id",
                    slot.slot_id,
                )
                .execute()
            )

        except Exception as exc:

            raise RuntimeError(
                "Impossible de supprimer la configuration du slot."
            ) from exc

    # ==========================================================
    # Provisionnement explicite
    # ==========================================================

    async def get_or_create_default(
        self,
        *,
        slot: Slot,
        asset_symbol: str,
        strategy: Strategy,
        strategy_timeframe_profile: TimeframeProfile,
        execution_mode: TradingMode,
        capital_max: float,
        risk_type: RiskType,
        risk_max: float,
        leverage_max: int,
    ) -> SlotConfig:
        """
        Retourne la configuration du slot.

        Si une configuration existe déjà en base, elle est retournée
        telle quelle (les arguments métier ne sont PAS appliqués par
       -dessus).

        Si aucune configuration n'existe, un SlotConfig complet est
        construit avec les valeurs métier fournies (les 8 champs sans
        défaut canonique) puis persisté. Les champs restants utilisent
        les valeurs par défaut du dataclass SlotConfig :
            max_positions=1,
            dynamic_stop_loss_enabled=DYNAMIC_STOP_LOSS_ENABLED,
            dynamic_take_profit_enabled=False,
            stop_loss_monitor_timeframe=None,
            take_profit_monitor_timeframe=None.

        IMPORTANT : Aucune valeur métier par défaut n'est inventée
        ici. L'appelant DOIT fournir explicitement les 8 paramètres
        requis par SlotConfig sans défaut.
        """

        existing = await self.get(
            slot=slot,
        )

        if existing is not None:
            return existing

        config = SlotConfig(
            asset_symbol=asset_symbol,
            strategy=strategy,
            strategy_timeframe_profile=strategy_timeframe_profile,
            execution_mode=execution_mode,
            capital_max=capital_max,
            risk_type=risk_type,
            risk_max=risk_max,
            leverage_max=leverage_max,
        )

        await self.create(
            slot=slot,
            config=config,
        )

        return config
