"""
risk_management/tp_sl_policy.py

Moteur central pur, déterministe et sans I/O pour l'évaluation des politiques
TP/SL (`FIXED` et `DYNAMIC`), strictement basé sur `Decimal`.

Responsabilités :
- Définir les contrats immuables `TpSlMode`, `TpSlPolicySnapshot`, `TpSlDecision`.
- Valider la cohérence des configurations (D1-D5).
- Fournir un fallback `FIXED` conservateur pour les positions anciennes sans snapshot (D4).
- Évaluer de manière symétrique BUY/SELL :
  1. Sorties (`STOP_LOSS` prioritaire sur `TAKE_PROFIT` sur la même bougie).
  2. Break-Even à `+kR` (configurable, défaut `+1R`).
  3. Trailing Stop SMC après Break-Even (sans jamais reculer).
  4. Dynamic Take Profit via `DynamicTakeProfitEngine` (opt-in, sans jamais reculer).

Aucune dépendance vers SQLite, OKX, Telegram, `PaperExecutionEngine` ou `TradeManager`.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum
import json
from typing import Any, Sequence

from risk_management.atr import calculate_atr
from risk_management.take_profit.engine import DynamicTakeProfitEngine
from risk_management.take_profit.metrics import TakeProfitMetrics
from risk_management.volatility import calculate_volatility
from strategy.models import Bias, TradeSide
from strategy.smc.bos import find_bos
from strategy.smc.pivots import find_pivots


_ZERO = Decimal("0")


class TpSlMode(str, Enum):
    """Mode de gestion TP/SL figé par position."""

    FIXED = "FIXED"
    DYNAMIC = "DYNAMIC"


class TpSlExitReason(str, Enum):
    """Raison déterministe de sortie sur bougie clôturée."""

    STOP_LOSS = "STOP_LOSS"
    TAKE_PROFIT = "TAKE_PROFIT"


def _require_decimal(
    value: Any,
    field_name: str,
    *,
    strictly_positive: bool = False,
    non_negative: bool = False,
) -> Decimal:
    """Valide strictement un Decimal (refuse `float`, `bool`, `NaN`, `Infinity`)."""
    if isinstance(value, bool):
        raise ValueError(f"{field_name} ne peut pas être un booléen.")
    if isinstance(value, float):
        raise ValueError(f"{field_name} doit être un Decimal (float interdit).")
    if not isinstance(value, Decimal):
        raise ValueError(f"{field_name} doit être une instance de Decimal.")
    if not value.is_finite():
        raise ValueError(f"{field_name} doit être un Decimal fini.")
    if strictly_positive and value <= _ZERO:
        raise ValueError(f"{field_name} doit être strictement positif.")
    if non_negative and value < _ZERO:
        raise ValueError(f"{field_name} doit être positif ou nul.")
    return value


def _parse_json_decimal(value: Any, field_name: str) -> Decimal:
    """Convertit une représentation texte/entier/Decimal issue de JSON vers Decimal."""
    if isinstance(value, bool) or isinstance(value, float):
        raise ValueError(f"{field_name} invalide dans le snapshot JSON (float/bool interdit).")
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (str, int)):
        try:
            parsed = Decimal(str(value))
        except InvalidOperation as exc:
            raise ValueError(f"{field_name} n'est pas un Decimal valide : {value!r}") from exc
        if not parsed.is_finite():
            raise ValueError(f"{field_name} doit être fini.")
        return parsed
    raise ValueError(f"{field_name} invalide dans le snapshot JSON : {type(value).__name__}")


def _to_dec(value: Any) -> Decimal:
    """Conversion sûre d'une valeur OHLC / pivot vers Decimal."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"Valeur Decimal non finie : {value!r}")
        return value
    try:
        parsed = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"Impossible de convertir {value!r} en Decimal.") from exc
    if not parsed.is_finite():
        raise ValueError(f"Valeur non finie : {value!r}")
    return parsed


def _normalize_side(side: TradeSide | str) -> TradeSide:
    """Normalise le sens de position vers TradeSide.BUY ou TradeSide.SELL."""
    if isinstance(side, TradeSide):
        return side
    if isinstance(side, str):
        cleaned = side.strip().upper()
        if cleaned == "BUY":
            return TradeSide.BUY
        if cleaned == "SELL":
            return TradeSide.SELL
    raise ValueError(f"Sens de position invalide : {side!r} (attendu BUY ou SELL).")


def _normalize_mode(mode: TpSlMode | str) -> TpSlMode:
    if isinstance(mode, TpSlMode):
        return mode
    if isinstance(mode, str):
        cleaned = mode.strip().upper()
        if cleaned == TpSlMode.FIXED.value:
            return TpSlMode.FIXED
        if cleaned == TpSlMode.DYNAMIC.value:
            return TpSlMode.DYNAMIC
    raise ValueError(f"Mode TP/SL invalide : {mode!r} (attendu FIXED ou DYNAMIC).")


@dataclass(frozen=True, slots=True)
class TpSlPolicySnapshot:
    """
    Configuration TP/SL immuable figée à l'ouverture d'une position.

    Décisions appliquées :
    - D1 : `enable_dynamic_tp` est `False` par défaut et activable indépendamment.
    - D2 : Break-Even et Trailing Stop sont séparables ; Trailing exige Break-Even.
    - D4 : `from_json(None)` retourne le fallback conservateur `FIXED`.
    """

    mode: TpSlMode = TpSlMode.FIXED
    enable_break_even: bool = False
    enable_trailing_stop: bool = False
    enable_dynamic_tp: bool = False
    break_even_r_multiple: Decimal = Decimal("1")
    trailing_pivot_window: int = 2
    low_volatility_threshold: Decimal = Decimal("0.8")
    low_volatility_move_ratio: Decimal = Decimal("0.005")
    stop_loss_monitor_timeframe: str | None = None
    take_profit_monitor_timeframe: str | None = None
    schema_version: int = 1

    def __post_init__(self) -> None:
        normalized_mode = _normalize_mode(self.mode)
        object.__setattr__(self, "mode", normalized_mode)

        for flag_name in ("enable_break_even", "enable_trailing_stop", "enable_dynamic_tp"):
            if not isinstance(getattr(self, flag_name), bool):
                raise ValueError(f"{flag_name} doit être un booléen.")

        if normalized_mode == TpSlMode.FIXED and (
            self.enable_break_even or self.enable_trailing_stop or self.enable_dynamic_tp
        ):
            raise ValueError(
                "Configuration incohérente : aucun mécanisme dynamique ne peut être activé en mode FIXED."
            )

        # Règle métier : Dynamic TP activé implique automatiquement Dynamic SL activé
        # (Break-Even activé au minimum, tout en préservant l'indépendance du Trailing Stop).
        if self.enable_dynamic_tp and not self.enable_break_even and not self.enable_trailing_stop:
            object.__setattr__(self, "enable_break_even", True)

        if self.enable_trailing_stop and not self.enable_break_even:
            raise ValueError(
                "Configuration incohérente : le Trailing Stop exige l'activation du Break-Even."
            )

        for tf_field in ("stop_loss_monitor_timeframe", "take_profit_monitor_timeframe"):
            raw_tf = getattr(self, tf_field)
            if raw_tf is None:
                continue
            if not isinstance(raw_tf, str):
                raise ValueError(f"{tf_field} doit être une chaîne de caractères ou None.")
            cleaned_tf = raw_tf.strip().lower()
            object.__setattr__(self, tf_field, cleaned_tf or None)

        _require_decimal(
            self.break_even_r_multiple,
            "break_even_r_multiple",
            strictly_positive=True,
        )
        _require_decimal(
            self.low_volatility_threshold,
            "low_volatility_threshold",
            non_negative=True,
        )
        _require_decimal(
            self.low_volatility_move_ratio,
            "low_volatility_move_ratio",
            non_negative=True,
        )

        if isinstance(self.trailing_pivot_window, bool) or not isinstance(
            self.trailing_pivot_window, int
        ):
            raise ValueError("trailing_pivot_window doit être un entier.")
        if self.trailing_pivot_window < 1:
            raise ValueError("trailing_pivot_window doit être >= 1.")

        if isinstance(self.schema_version, bool) or not isinstance(self.schema_version, int):
            raise ValueError("schema_version doit être un entier.")
        if self.schema_version < 1:
            raise ValueError("schema_version doit être >= 1.")

    @classmethod
    def fixed(cls) -> TpSlPolicySnapshot:
        """Politique FIXED stricte (aucun déplacement SL/TP)."""
        return cls(mode=TpSlMode.FIXED)

    @classmethod
    def dynamic(
        cls,
        *,
        enable_break_even: bool = True,
        enable_trailing_stop: bool = True,
        enable_dynamic_tp: bool = False,
        break_even_r_multiple: Decimal = Decimal("1"),
        trailing_pivot_window: int = 2,
        low_volatility_threshold: Decimal = Decimal("0.8"),
        low_volatility_move_ratio: Decimal = Decimal("0.005"),
        stop_loss_monitor_timeframe: str | None = None,
        take_profit_monitor_timeframe: str | None = None,
    ) -> TpSlPolicySnapshot:
        """Construit une politique DYNAMIC avec Dynamic TP désactivé par défaut (D1)."""
        return cls(
            mode=TpSlMode.DYNAMIC,
            enable_break_even=enable_break_even,
            enable_trailing_stop=enable_trailing_stop,
            enable_dynamic_tp=enable_dynamic_tp,
            break_even_r_multiple=break_even_r_multiple,
            trailing_pivot_window=trailing_pivot_window,
            low_volatility_threshold=low_volatility_threshold,
            low_volatility_move_ratio=low_volatility_move_ratio,
            stop_loss_monitor_timeframe=stop_loss_monitor_timeframe,
            take_profit_monitor_timeframe=take_profit_monitor_timeframe,
        )

    def to_dict(self) -> dict[str, Any]:
        """Sérialise le snapshot en dictionnaire compatible JSON avec Decimal en texte."""
        return {
            "schema_version": self.schema_version,
            "mode": self.mode.value,
            "enable_break_even": self.enable_break_even,
            "enable_trailing_stop": self.enable_trailing_stop,
            "enable_dynamic_tp": self.enable_dynamic_tp,
            "break_even_r_multiple": str(self.break_even_r_multiple),
            "trailing_pivot_window": self.trailing_pivot_window,
            "low_volatility_threshold": str(self.low_volatility_threshold),
            "low_volatility_move_ratio": str(self.low_volatility_move_ratio),
            "stop_loss_monitor_timeframe": self.stop_loss_monitor_timeframe,
            "take_profit_monitor_timeframe": self.take_profit_monitor_timeframe,
        }

    def to_json(self) -> str:
        """Sérialise le snapshot de manière déterministe en JSON."""
        return json.dumps(self.to_dict(), sort_keys=True)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TpSlPolicySnapshot:
        """Reconstruit et valide un snapshot depuis un dictionnaire."""
        if not isinstance(data, dict):
            raise ValueError("Le snapshot TP/SL doit être un dictionnaire.")
        return cls(
            mode=_normalize_mode(data.get("mode", TpSlMode.FIXED.value)),
            enable_break_even=bool(data.get("enable_break_even", False)),
            enable_trailing_stop=bool(data.get("enable_trailing_stop", False)),
            enable_dynamic_tp=bool(data.get("enable_dynamic_tp", False)),
            break_even_r_multiple=_parse_json_decimal(
                data.get("break_even_r_multiple", "1"),
                "break_even_r_multiple",
            ),
            trailing_pivot_window=int(data.get("trailing_pivot_window", 2)),
            low_volatility_threshold=_parse_json_decimal(
                data.get("low_volatility_threshold", "0.8"),
                "low_volatility_threshold",
            ),
            low_volatility_move_ratio=_parse_json_decimal(
                data.get("low_volatility_move_ratio", "0.005"),
                "low_volatility_move_ratio",
            ),
            stop_loss_monitor_timeframe=data.get("stop_loss_monitor_timeframe"),
            take_profit_monitor_timeframe=data.get("take_profit_monitor_timeframe"),
            schema_version=int(data.get("schema_version", 1)),
        )

    @classmethod
    def from_json(cls, raw: str | None) -> TpSlPolicySnapshot:
        """
        Reconstruit un snapshot depuis JSON.
        D4 : si `raw` est `None` ou vide (position ancienne sans snapshot),
        retourne le fallback conservateur `FIXED`.
        """
        if raw is None or not str(raw).strip():
            return cls.fixed()
        parsed = json.loads(raw)
        return cls.from_dict(parsed)


@dataclass(frozen=True, slots=True)
class TpSlDecision:
    """Décision immuable retournée par `TpSlPolicyEvaluator.evaluate()`."""

    action: str  # "HOLD" | "STOP_LOSS" | "TAKE_PROFIT"
    exit_reason: TpSlExitReason | None = None
    exit_price: Decimal | None = None
    new_stop_loss: Decimal | None = None
    new_take_profit: Decimal | None = None
    is_be_reached: bool = False
    last_swing_sl: Decimal | None = None
    break_even_triggered: bool = False
    trailing_triggered: bool = False
    dynamic_tp_triggered: bool = False

    @property
    def should_close(self) -> bool:
        return self.exit_reason is not None

    @property
    def sl_updated(self) -> bool:
        return self.new_stop_loss is not None

    @property
    def tp_updated(self) -> bool:
        return self.new_take_profit is not None


class TpSlPolicyEvaluator:
    """
    Évaluateur pur, déterministe et sans I/O des règles TP/SL communes à Paper et Demo.
    """

    @staticmethod
    def evaluate(
        *,
        policy: TpSlPolicySnapshot,
        side: TradeSide | str,
        entry_price: Decimal,
        current_stop_loss: Decimal,
        current_take_profit: Decimal,
        candles: Sequence[Any],
        initial_stop_loss: Decimal | None = None,
        is_be_reached: bool = False,
        last_swing_sl: Decimal | None = None,
        timeframe_profile: Any | None = None,
        timeframe: str | None = None,
    ) -> TpSlDecision:
        """
        Évalue la bougie la plus récente selon la politique figée de la position.

        Ordre de priorité strict :
        1. Validation des entrées `Decimal` et du sens BUY/SELL.
        2. Vérification de sortie (`STOP_LOSS` prioritaire sur `TAKE_PROFIT`).
        3. Garde `FIXED` : aucun déplacement SL/TP.
        4. Break-Even à `+kR` si activé et non encore atteint.
        5. Trailing Stop SMC si activé et Break-Even atteint.
        6. Dynamic Take Profit via `DynamicTakeProfitEngine` si activé.
        """
        if not isinstance(policy, TpSlPolicySnapshot):
            raise ValueError("policy doit être une instance de TpSlPolicySnapshot.")

        normalized_side = _normalize_side(side)
        entry_px = _require_decimal(entry_price, "entry_price", strictly_positive=True)
        sl = _require_decimal(current_stop_loss, "current_stop_loss", strictly_positive=True)
        tp = _require_decimal(current_take_profit, "current_take_profit", strictly_positive=True)

        risk_ref_sl = sl
        if initial_stop_loss is not None:
            risk_ref_sl = _require_decimal(
                initial_stop_loss,
                "initial_stop_loss",
                strictly_positive=True,
            )

        tracked_swing_sl: Decimal | None = None
        if last_swing_sl is not None:
            tracked_swing_sl = _require_decimal(
                last_swing_sl,
                "last_swing_sl",
                strictly_positive=True,
            )

        if not isinstance(is_be_reached, bool):
            raise ValueError("is_be_reached doit être un booléen.")

        if not candles:
            return TpSlDecision(
                action="HOLD",
                is_be_reached=is_be_reached,
                last_swing_sl=tracked_swing_sl,
            )

        last_candle = candles[-1]
        candle_high = _to_dec(last_candle.high)
        candle_low = _to_dec(last_candle.low)
        current_price = _to_dec(last_candle.close)

        # 1. Vérification des sorties (règle conservatrice : SL avant TP).
        exit_decision = TpSlPolicyEvaluator._check_exit(
            side=normalized_side,
            candle_high=candle_high,
            candle_low=candle_low,
            stop_loss=sl,
            take_profit=tp,
            is_be_reached=is_be_reached,
            last_swing_sl=tracked_swing_sl,
        )
        if exit_decision is not None:
            return exit_decision

        # 2. Mode FIXED : aucun mécanisme dynamique.
        if policy.mode == TpSlMode.FIXED:
            return TpSlDecision(
                action="HOLD",
                is_be_reached=is_be_reached,
                last_swing_sl=tracked_swing_sl,
            )

        effective_sl = sl
        effective_be = is_be_reached
        effective_swing_sl = tracked_swing_sl
        new_sl: Decimal | None = None
        new_tp: Decimal | None = None
        be_triggered = False
        trailing_triggered = False
        dynamic_tp_triggered = False

        # Filtrage des timeframes de surveillance figés (n'affecte jamais la vérification de sortie).
        normalized_tf = timeframe.strip().lower() if isinstance(timeframe, str) and timeframe.strip() else None
        allow_dyn_sl = (
            normalized_tf is None
            or policy.stop_loss_monitor_timeframe is None
            or normalized_tf == policy.stop_loss_monitor_timeframe
        )
        allow_dyn_tp = (
            normalized_tf is None
            or policy.take_profit_monitor_timeframe is None
            or normalized_tf == policy.take_profit_monitor_timeframe
        )

        # 3. Break-Even à +kR.
        if allow_dyn_sl and policy.enable_break_even and not effective_be:
            be_candidate = TpSlPolicyEvaluator._compute_break_even(
                side=normalized_side,
                entry_price=entry_px,
                risk_ref_sl=risk_ref_sl,
                current_sl=effective_sl,
                current_price=current_price,
                r_multiple=policy.break_even_r_multiple,
            )
            if be_candidate is not None:
                effective_sl = be_candidate
                new_sl = be_candidate
                effective_be = True
                be_triggered = True

        # 4. Trailing Stop SMC (uniquement après Break-Even).
        if allow_dyn_sl and policy.enable_trailing_stop and effective_be:
            trailing_candidate = TpSlPolicyEvaluator._compute_trailing_stop(
                side=normalized_side,
                candles=candles,
                current_sl=effective_sl,
                last_swing_sl=effective_swing_sl,
                pivot_window=policy.trailing_pivot_window,
                low_volatility_threshold=policy.low_volatility_threshold,
                low_volatility_move_ratio=policy.low_volatility_move_ratio,
            )
            if trailing_candidate is not None:
                effective_sl = trailing_candidate
                new_sl = trailing_candidate
                effective_swing_sl = trailing_candidate
                trailing_triggered = True

        # 5. Dynamic Take Profit (opt-in indépendant, jamais de recul).
        if allow_dyn_tp and policy.enable_dynamic_tp and len(candles) >= 3:
            tp_candidate = TpSlPolicyEvaluator._compute_dynamic_tp(
                side=normalized_side,
                entry_price=entry_px,
                current_price=current_price,
                current_tp=tp,
                candles=candles,
                pivot_window=policy.trailing_pivot_window,
                timeframe_profile=timeframe_profile,
            )
            if tp_candidate is not None:
                new_tp = tp_candidate
                dynamic_tp_triggered = True

        return TpSlDecision(
            action="HOLD",
            new_stop_loss=new_sl,
            new_take_profit=new_tp,
            is_be_reached=effective_be,
            last_swing_sl=effective_swing_sl,
            break_even_triggered=be_triggered,
            trailing_triggered=trailing_triggered,
            dynamic_tp_triggered=dynamic_tp_triggered,
        )

    @staticmethod
    def _check_exit(
        *,
        side: TradeSide,
        candle_high: Decimal,
        candle_low: Decimal,
        stop_loss: Decimal,
        take_profit: Decimal,
        is_be_reached: bool,
        last_swing_sl: Decimal | None,
    ) -> TpSlDecision | None:
        if side == TradeSide.BUY:
            if candle_low <= stop_loss:
                return TpSlDecision(
                    action=TpSlExitReason.STOP_LOSS.value,
                    exit_reason=TpSlExitReason.STOP_LOSS,
                    exit_price=stop_loss,
                    is_be_reached=is_be_reached,
                    last_swing_sl=last_swing_sl,
                )
            if candle_high >= take_profit:
                return TpSlDecision(
                    action=TpSlExitReason.TAKE_PROFIT.value,
                    exit_reason=TpSlExitReason.TAKE_PROFIT,
                    exit_price=take_profit,
                    is_be_reached=is_be_reached,
                    last_swing_sl=last_swing_sl,
                )
        else:
            if candle_high >= stop_loss:
                return TpSlDecision(
                    action=TpSlExitReason.STOP_LOSS.value,
                    exit_reason=TpSlExitReason.STOP_LOSS,
                    exit_price=stop_loss,
                    is_be_reached=is_be_reached,
                    last_swing_sl=last_swing_sl,
                )
            if candle_low <= take_profit:
                return TpSlDecision(
                    action=TpSlExitReason.TAKE_PROFIT.value,
                    exit_reason=TpSlExitReason.TAKE_PROFIT,
                    exit_price=take_profit,
                    is_be_reached=is_be_reached,
                    last_swing_sl=last_swing_sl,
                )
        return None

    @staticmethod
    def _compute_break_even(
        *,
        side: TradeSide,
        entry_price: Decimal,
        risk_ref_sl: Decimal,
        current_sl: Decimal,
        current_price: Decimal,
        r_multiple: Decimal,
    ) -> Decimal | None:
        risk = abs(entry_price - risk_ref_sl)
        if risk <= _ZERO:
            return None
        trigger_distance = risk * r_multiple

        if side == TradeSide.BUY:
            if current_price >= entry_price + trigger_distance and entry_price > current_sl:
                return entry_price
        else:
            if current_price <= entry_price - trigger_distance and entry_price < current_sl:
                return entry_price
        return None

    @staticmethod
    def _compute_trailing_stop(
        *,
        side: TradeSide,
        candles: Sequence[Any],
        current_sl: Decimal,
        last_swing_sl: Decimal | None,
        pivot_window: int,
        low_volatility_threshold: Decimal,
        low_volatility_move_ratio: Decimal,
    ) -> Decimal | None:
        if len(candles) < (2 * pivot_window + 1):
            return None

        volatility = _to_dec(calculate_volatility(list(candles)))
        highs, lows = find_pivots(list(candles), window=pivot_window)

        move_threshold = (
            current_sl * low_volatility_move_ratio
            if volatility < low_volatility_threshold
            else _ZERO
        )

        if side == TradeSide.BUY:
            valid_lows = [_to_dec(p.price) for p in lows if _to_dec(p.price) > current_sl]
            if not valid_lows:
                return None
            candidate = valid_lows[-1]
            if last_swing_sl is not None and candidate <= last_swing_sl:
                return None
            if candidate > current_sl + move_threshold:
                return candidate
        else:
            valid_highs = [_to_dec(p.price) for p in highs if _to_dec(p.price) < current_sl]
            if not valid_highs:
                return None
            candidate = valid_highs[-1]
            if last_swing_sl is not None and candidate >= last_swing_sl:
                return None
            if candidate < current_sl - move_threshold:
                return candidate
        return None

    @staticmethod
    def _compute_dynamic_tp(
        *,
        side: TradeSide,
        entry_price: Decimal,
        current_price: Decimal,
        current_tp: Decimal,
        candles: Sequence[Any],
        pivot_window: int,
        timeframe_profile: Any | None,
    ) -> Decimal | None:
        candle_list = list(candles)
        volatility = calculate_volatility(candle_list)
        atr = calculate_atr(candle_list)
        if atr <= 0.0:
            trs = [abs(float(c.high) - float(c.low)) for c in candle_list]
            atr = (sum(trs) / len(trs)) if trs else (float(current_price) * 0.01)

        highs, lows = find_pivots(candle_list, window=pivot_window)

        if side == TradeSide.BUY:
            bias = Bias.BULLISH
            valid_targets = [p.price for p in highs if _to_dec(p.price) > current_tp]
            if not valid_targets:
                return None
            target_price = valid_targets[-1]
        else:
            bias = Bias.BEARISH
            valid_targets = [p.price for p in lows if _to_dec(p.price) < current_tp]
            if not valid_targets:
                return None
            target_price = valid_targets[-1]

        bos = find_bos(candle_list, bias, highs, lows)
        metrics = TakeProfitMetrics(
            side=bias,
            entry_price=float(entry_price),
            current_price=float(current_price),
            current_take_profit=float(current_tp),
            timeframe_profile=timeframe_profile,  # type: ignore[arg-type]
            bos=bos,
            mss=None,
            liquidity=None,
            target_price=float(target_price),
            atr=float(atr),
            volatility=float(volatility),
        )
        raw_candidate = DynamicTakeProfitEngine._calculate_new_take_profit(metrics)
        if raw_candidate is None:
            return None

        candidate_dec = _to_dec(raw_candidate)
        if side == TradeSide.BUY and candidate_dec <= current_tp:
            return None
        if side == TradeSide.SELL and candidate_dec >= current_tp:
            return None
        return candidate_dec
