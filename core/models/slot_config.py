from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from config.mode import TradingMode
from config.risk_management import (
    DYNAMIC_STOP_LOSS_ENABLED,
)
from config.risk_profiles import RiskType
from config.strategies import Strategy
from config.timeframe_profiles import (
    MONITOR_TIMEFRAMES,
    TimeframeProfile,
)
from core.models.timeframe_roles import TimeframeRoleConfig


@dataclass(slots=True)
class SlotConfig:
    """
    Préférences et limites modifiables d'un slot.

    Contient uniquement la configuration et les limites du slot.
    N'inclut aucun état de position, PnL, Trade, données Binance
    ni logique Telegram/Supabase.
    """

    asset_symbol: str
    strategy: Strategy
    strategy_timeframe_profile: TimeframeProfile | None = None
    execution_mode: TradingMode = TradingMode.AUTO

    capital_max: float = 1000.0
    risk_type: RiskType = RiskType.FIXED
    risk_max: float = 10.0
    leverage_max: int = 1
    max_positions: int = 1
    max_trades: int | None = None

    dynamic_stop_loss_enabled: bool = DYNAMIC_STOP_LOSS_ENABLED
    dynamic_take_profit_enabled: bool = False

    stop_loss_monitor_timeframe: str | None = None
    take_profit_monitor_timeframe: str | None = None
    timeframe_roles: TimeframeRoleConfig | None = None

    tp_sl_mode: str = "DYNAMIC"
    break_even_enabled: bool = DYNAMIC_STOP_LOSS_ENABLED
    trailing_stop_enabled: bool = DYNAMIC_STOP_LOSS_ENABLED
    paper_initial_capital: float | None = None

    def __init__(
        self,
        asset_symbol: str,
        strategy: Strategy,
        strategy_timeframe_profile: TimeframeProfile | None = None,
        execution_mode: TradingMode = TradingMode.AUTO,
        capital_max: float = 1000.0,
        risk_type: RiskType = RiskType.FIXED,
        risk_max: float = 10.0,
        leverage_max: int = 1,
        max_positions: int = 1,
        max_trades: int | None = None,
        dynamic_stop_loss_enabled: bool = DYNAMIC_STOP_LOSS_ENABLED,
        dynamic_take_profit_enabled: bool = False,
        stop_loss_monitor_timeframe: str | None = None,
        take_profit_monitor_timeframe: str | None = None,
        timeframe_roles: TimeframeRoleConfig | None = None,
        tp_sl_mode: str | None = None,
        break_even_enabled: bool | None = None,
        trailing_stop_enabled: bool | None = None,
        paper_initial_capital: float | None = None,
    ) -> None:
        resolved_mode = (
            str(tp_sl_mode).strip().upper()
            if tp_sl_mode is not None
            else ("DYNAMIC" if (dynamic_stop_loss_enabled or dynamic_take_profit_enabled) else "FIXED")
        )
        if resolved_mode not in ("FIXED", "DYNAMIC"):
            raise ValueError(f"tp_sl_mode invalide : {tp_sl_mode!r} (attendu FIXED ou DYNAMIC).")

        if resolved_mode == "FIXED":
            if break_even_enabled is True or trailing_stop_enabled is True:
                raise ValueError(
                    "Configuration invalide : Break-Even et Trailing Stop doivent être désactivés en mode FIXED."
                )
            resolved_be = False
            resolved_trail = False
            if tp_sl_mode is not None and dynamic_take_profit_enabled:
                raise ValueError(
                    "Configuration invalide : Dynamic TP ne peut pas être activé en mode FIXED."
                )
            resolved_dyn_sl = False
            resolved_dyn_tp = False
        else:
            resolved_be = bool(dynamic_stop_loss_enabled) if break_even_enabled is None else bool(break_even_enabled)
            resolved_trail = bool(dynamic_stop_loss_enabled) if trailing_stop_enabled is None else bool(trailing_stop_enabled)
            resolved_dyn_tp = bool(dynamic_take_profit_enabled)
            if resolved_trail and not resolved_be:
                raise ValueError(
                    "Configuration invalide : le Trailing Stop exige l'activation du Break-Even."
                )
            resolved_dyn_sl = resolved_be or resolved_trail

        object.__setattr__(self, "asset_symbol", asset_symbol)
        object.__setattr__(self, "strategy", strategy)
        object.__setattr__(self, "execution_mode", execution_mode)
        object.__setattr__(self, "capital_max", capital_max)
        object.__setattr__(self, "risk_type", risk_type)
        object.__setattr__(self, "risk_max", risk_max)
        object.__setattr__(self, "leverage_max", leverage_max)
        object.__setattr__(self, "max_positions", max_positions)
        object.__setattr__(self, "max_trades", max_trades)
        object.__setattr__(self, "tp_sl_mode", resolved_mode)
        object.__setattr__(self, "break_even_enabled", resolved_be)
        object.__setattr__(self, "trailing_stop_enabled", resolved_trail)
        object.__setattr__(self, "dynamic_stop_loss_enabled", resolved_dyn_sl)
        object.__setattr__(self, "dynamic_take_profit_enabled", resolved_dyn_tp)
        object.__setattr__(self, "stop_loss_monitor_timeframe", stop_loss_monitor_timeframe)
        object.__setattr__(self, "take_profit_monitor_timeframe", take_profit_monitor_timeframe)
        object.__setattr__(self, "paper_initial_capital", paper_initial_capital)

        # Priorité de configuration des timeframes :
        # 1. timeframe_roles explicitement fourni
        # 2. sinon adaptation automatique depuis strategy_timeframe_profile
        if timeframe_roles is not None:
            _validate_timeframe_roles(timeframe_roles)
            object.__setattr__(self, "timeframe_roles", timeframe_roles)
            if strategy_timeframe_profile is not None:
                _validate_timeframe_profile(strategy_timeframe_profile)
                object.__setattr__(self, "strategy_timeframe_profile", strategy_timeframe_profile)
            else:
                # Synthèse d'un TimeframeProfile pour compatibilité ascendante
                context_tf = timeframe_roles.get("context", timeframe_roles.trigger_timeframe)
                entry_tf = timeframe_roles.trigger_timeframe
                synth = TimeframeProfile(
                    id=0,
                    name=f"{context_tf.upper()}/{entry_tf.upper()}",
                    htf=context_tf,
                    ltf=entry_tf,
                )
                object.__setattr__(self, "strategy_timeframe_profile", synth)
        elif strategy_timeframe_profile is not None:
            _validate_timeframe_profile(strategy_timeframe_profile)
            object.__setattr__(self, "strategy_timeframe_profile", strategy_timeframe_profile)
            object.__setattr__(
                self,
                "timeframe_roles",
                TimeframeRoleConfig.from_legacy_profile(strategy_timeframe_profile),
            )
        else:
            raise ValueError(
                "Au moins un parmi strategy_timeframe_profile ou timeframe_roles doit être fourni."
            )

        self.__post_init__()

    def __post_init__(self) -> None:
        _validate_asset_symbol(self.asset_symbol)
        _validate_strategy(self.strategy)
        if self.strategy_timeframe_profile is not None:
            _validate_timeframe_profile(self.strategy_timeframe_profile)
        if self.timeframe_roles is not None:
            _validate_timeframe_roles(self.timeframe_roles)
        _validate_execution_mode(self.execution_mode)
        _validate_capital_max(self.capital_max)
        _validate_risk_type(self.risk_type)
        _validate_risk_max(self.risk_max)
        _validate_leverage_max(self.leverage_max)
        _validate_max_positions(self.max_positions)
        _validate_max_trades(self.max_trades)
        _validate_monitor_timeframe(
            self.stop_loss_monitor_timeframe,
            "stop_loss_monitor_timeframe",
        )
        _validate_monitor_timeframe(
            self.take_profit_monitor_timeframe,
            "take_profit_monitor_timeframe",
        )
        if self.paper_initial_capital is not None:
            if isinstance(self.paper_initial_capital, bool) or not isinstance(
                self.paper_initial_capital, (int, float)
            ):
                raise TypeError("paper_initial_capital doit être numérique (int ou float).")
            if self.paper_initial_capital <= 0:
                raise ValueError("paper_initial_capital doit être strictement positif.")
        self._enforce_tp_sl_invariant()

    def __setattr__(
        self,
        name: str,
        value: Any,
    ) -> None:
        if name == "asset_symbol":
            _validate_asset_symbol(value)
        elif name == "strategy":
            _validate_strategy(value)
        elif name == "strategy_timeframe_profile":
            _validate_timeframe_profile(value)
            object.__setattr__(self, name, value)
            if value is not None:
                object.__setattr__(
                    self,
                    "timeframe_roles",
                    TimeframeRoleConfig.from_legacy_profile(value),
                )
            return
        elif name == "timeframe_roles":
            _validate_timeframe_roles(value)
            object.__setattr__(self, name, value)
            return
        elif name == "execution_mode":
            _validate_execution_mode(value)
        elif name == "capital_max":
            _validate_capital_max(value)
        elif name == "risk_type":
            _validate_risk_type(value)
        elif name == "risk_max":
            _validate_risk_max(value)
        elif name == "leverage_max":
            _validate_leverage_max(value)
        elif name == "max_positions":
            _validate_max_positions(value)
        elif name == "max_trades":
            _validate_max_trades(value)
        elif name in (
            "stop_loss_monitor_timeframe",
            "take_profit_monitor_timeframe",
        ):
            _validate_monitor_timeframe(value, name)
        elif name == "dynamic_stop_loss_enabled":
            if (
                not value
                and getattr(
                    self,
                    "dynamic_take_profit_enabled",
                    False,
                )
            ):
                value = True
        elif name == "dynamic_take_profit_enabled":
            object.__setattr__(self, name, value)
            if value:
                object.__setattr__(
                    self,
                    "dynamic_stop_loss_enabled",
                    True,
                )
            return

        object.__setattr__(self, name, value)

    def to_tp_sl_policy_snapshot(self):
        """Construit un `TpSlPolicySnapshot` validé depuis la configuration du slot."""
        from risk_management.tp_sl_policy import TpSlPolicySnapshot

        if self.tp_sl_mode == "FIXED":
            return TpSlPolicySnapshot.fixed()
        return TpSlPolicySnapshot.dynamic(
            enable_break_even=bool(self.break_even_enabled),
            enable_trailing_stop=bool(self.trailing_stop_enabled),
            enable_dynamic_tp=bool(self.dynamic_take_profit_enabled),
            stop_loss_monitor_timeframe=self.stop_loss_monitor_timeframe,
            take_profit_monitor_timeframe=self.take_profit_monitor_timeframe,
        )

    def _enforce_tp_sl_invariant(self) -> None:
        if self.tp_sl_mode == "FIXED":
            object.__setattr__(self, "break_even_enabled", False)
            object.__setattr__(self, "trailing_stop_enabled", False)
            object.__setattr__(self, "dynamic_stop_loss_enabled", False)
            object.__setattr__(self, "dynamic_take_profit_enabled", False)
            return
        if self.trailing_stop_enabled and not self.break_even_enabled:
            raise ValueError(
                "Configuration invalide : le Trailing Stop exige l'activation du Break-Even."
            )
        if (
            self.dynamic_take_profit_enabled
            and not self.dynamic_stop_loss_enabled
        ):
            object.__setattr__(
                self,
                "dynamic_stop_loss_enabled",
                True,
            )


def _validate_asset_symbol(value: Any) -> None:
    if not isinstance(value, str):
        raise TypeError(
            "asset_symbol doit être de type str"
        )
    if not value.strip():
        raise ValueError(
            "asset_symbol ne doit pas être vide"
        )


def _validate_strategy(value: Any) -> None:
    if not isinstance(value, Strategy):
        raise TypeError(
            "strategy doit être une instance de Strategy"
        )


def _validate_timeframe_profile(value: Any) -> None:
    if not isinstance(value, TimeframeProfile):
        raise TypeError(
            "strategy_timeframe_profile doit être une instance "
            "de TimeframeProfile"
        )


def _validate_execution_mode(value: Any) -> None:
    if not isinstance(value, TradingMode):
        raise TypeError(
            "execution_mode doit être une instance de TradingMode"
        )


def _validate_capital_max(value: Any) -> None:
    if isinstance(value, bool) or not isinstance(
        value, (int, float)
    ):
        raise TypeError(
            "capital_max doit être un nombre (float)"
        )
    if value <= 0:
        raise ValueError(
            "capital_max doit être strictement positif (> 0)"
        )


def _validate_risk_type(value: Any) -> None:
    if not isinstance(value, RiskType):
        raise TypeError(
            "risk_type doit être une instance de RiskType"
        )


def _validate_risk_max(value: Any) -> None:
    if isinstance(value, bool) or not isinstance(
        value, (int, float)
    ):
        raise TypeError(
            "risk_max doit être un nombre (float)"
        )
    if value <= 0:
        raise ValueError(
            "risk_max doit être strictement positif (> 0)"
        )


def _validate_leverage_max(value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(
            "leverage_max doit être un entier (int)"
        )
    if value <= 0:
        raise ValueError(
            "leverage_max doit être strictement positif (> 0)"
        )


def _validate_max_positions(value: Any) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(
            "max_positions doit être un entier (int)"
        )
    if value < 1:
        raise ValueError(
            "max_positions doit être supérieur ou égal à 1"
        )


def _validate_max_trades(value: Any) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(
            "max_trades doit être un entier (int) ou None"
        )
    if value < 1:
        raise ValueError(
            "max_trades doit être supérieur ou égal à 1 ou None"
        )


def _validate_monitor_timeframe(value: Any, field_name: str) -> None:
    if value is None:
        return
    if not isinstance(value, str):
        raise TypeError(
            f"{field_name} doit être une chaîne (str) ou None"
        )
    if value.lower() not in MONITOR_TIMEFRAMES:
        raise ValueError(
            f"{field_name} invalide : {value!r}. "
            f"Valeurs acceptées : {MONITOR_TIMEFRAMES}"
        )


def _validate_timeframe_roles(value: Any) -> None:
    if value is not None and not isinstance(value, TimeframeRoleConfig):
        raise TypeError(
            "timeframe_roles doit être une instance de TimeframeRoleConfig"
        )


