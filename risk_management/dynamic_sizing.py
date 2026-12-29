"""
risk_management/dynamic_sizing.py

Calculateur pur, déterministe et sans I/O de dimensionnement dynamique Paper Trading,
strictement basé sur `Decimal`.

PRINCIPES ARCHITECTURAUX :
1. Trois paramètres utilisateur par slot Paper :
   - `paper_initial_capital` : capital initial du compte `paper:<slot_id>`.
   - `capital_max`           : plafond de capital engagé par trade (`[1 USDT, capital_max]`).
   - `leverage_max`          : plafond de levier entier (`[x1, leverage_max]`).
   Le notionnel est dérivé exactement : `notional_value = margin_used * applied_leverage`.
2. Respect du budget de risque sans consommation systématique du maximum :
   - Si le `TradePlan` fournit une demande inférieure (`desired_capital`, `desired_risk_usdt`,
     `desired_risk_pct`, `requested_leverage`), cette borne inférieure est respectée.
   - Aucun score de setup arbitraire et aucun diviseur de volatilité non normalisé.
3. Sécurité de liquidation (MODÈLE D'ESTIMATION PAPER UNIQUEMENT) :
   - Plus petit levier entier sûr dans `[x1, leverage_max]` garantissant :
     * `margin_used <= capital_max`
     * `margin_used + entry_fee <= available_balance`
     * distance SL -> liquidation isolée estimée >= `liquidation_safety_buffer_ratio`
   - Paliers MMR conservateurs sélectionnés sur le notionnel RÉEL final.
   - ATTENTION : estimation locale Paper, NON garantie identique au moteur de risque d'OKX.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Sequence

from strategy.models import TradeSide


_ZERO = Decimal("0")
_ONE = Decimal("1")
MIN_CAPITAL_USDT = Decimal("1")


@dataclass(frozen=True, slots=True)
class MaintenanceMarginTier:
    """Palier de maintenance margin conservateur pour l'estimation Paper."""

    max_notional_usdt: Decimal | None  # None => palier supérieur sans plafond
    mmr: Decimal


# Paliers conservateurs de référence Paper (estimation locale, non contractuelle OKX).
DEFAULT_PAPER_MMR_TIERS: tuple[MaintenanceMarginTier, ...] = (
    MaintenanceMarginTier(max_notional_usdt=Decimal("50000"), mmr=Decimal("0.004")),
    MaintenanceMarginTier(max_notional_usdt=Decimal("250000"), mmr=Decimal("0.005")),
    MaintenanceMarginTier(max_notional_usdt=Decimal("1000000"), mmr=Decimal("0.010")),
    MaintenanceMarginTier(max_notional_usdt=None, mmr=Decimal("0.025")),
)


def _req_dec(value: Decimal, name: str, *, positive: bool = False, non_neg: bool = False) -> Decimal:
    if isinstance(value, (bool, float)) or not isinstance(value, Decimal):
        raise ValueError(f"{name} doit être un Decimal (float/bool interdit).")
    if not value.is_finite():
        raise ValueError(f"{name} doit être un Decimal fini.")
    if positive and value <= _ZERO:
        raise ValueError(f"{name} doit être strictement positif.")
    if non_neg and value < _ZERO:
        raise ValueError(f"{name} doit être positif ou nul.")
    return value


def _select_mmr(notional: Decimal, tiers: Sequence[MaintenanceMarginTier]) -> Decimal:
    for tier in tiers:
        if tier.max_notional_usdt is None or notional <= tier.max_notional_usdt:
            return tier.mmr
    return tiers[-1].mmr


def estimate_isolated_liquidation_price(
    *,
    side: TradeSide,
    entry_price: Decimal,
    leverage: int,
    mmr: Decimal,
) -> Decimal:
    """
    Estimation conservatrice du prix de liquidation en marge isolée (Paper uniquement).

    BUY  : liq ≈ entry * (1 - 1/leverage + mmr)
    SELL : liq ≈ entry * (1 + 1/leverage - mmr)
    """
    if leverage < 1:
        raise ValueError("leverage doit être >= 1.")
    inv_lev = _ONE / Decimal(leverage)
    if side == TradeSide.BUY:
        return max(_ZERO, entry_price * (_ONE - inv_lev + mmr))
    return entry_price * (_ONE + inv_lev - mmr)


@dataclass(frozen=True, slots=True)
class DynamicSizingRequest:
    """Entrées explicites alignées sur les 3 paramètres Paper + demandes réelles de TradePlan."""

    side: TradeSide
    entry_price: Decimal
    stop_loss: Decimal
    available_balance: Decimal
    capital_max: Decimal
    max_risk_usdt: Decimal
    leverage_max: int
    desired_capital: Decimal | None = None
    entry_fee_rate: Decimal = Decimal("0.001")
    exit_fee_rate: Decimal = Decimal("0.001")
    liquidation_safety_buffer_ratio: Decimal = Decimal("0.005")  # 0.5% au-delà du SL
    mmr_tiers: tuple[MaintenanceMarginTier, ...] = DEFAULT_PAPER_MMR_TIERS

    def __post_init__(self) -> None:
        if self.side not in (TradeSide.BUY, TradeSide.SELL):
            raise ValueError(f"Sens invalide : {self.side!r}")
        _req_dec(self.entry_price, "entry_price", positive=True)
        _req_dec(self.stop_loss, "stop_loss", positive=True)
        _req_dec(self.available_balance, "available_balance", non_neg=True)
        _req_dec(self.capital_max, "capital_max", positive=True)
        _req_dec(self.max_risk_usdt, "max_risk_usdt", positive=True)
        _req_dec(self.entry_fee_rate, "entry_fee_rate", non_neg=True)
        _req_dec(self.exit_fee_rate, "exit_fee_rate", non_neg=True)
        _req_dec(self.liquidation_safety_buffer_ratio, "liquidation_safety_buffer_ratio", non_neg=True)

        if self.capital_max < MIN_CAPITAL_USDT:
            raise ValueError(f"capital_max doit être >= {MIN_CAPITAL_USDT} USDT.")
        if self.desired_capital is not None:
            _req_dec(self.desired_capital, "desired_capital", positive=True)
        if isinstance(self.leverage_max, bool) or not isinstance(self.leverage_max, int) or self.leverage_max < 1:
            raise ValueError("leverage_max doit être un entier >= 1.")
        if not self.mmr_tiers:
            raise ValueError("mmr_tiers ne peut pas être vide.")
        if self.side == TradeSide.BUY and self.stop_loss >= self.entry_price:
            raise ValueError("Pour un BUY, stop_loss doit être strictement inférieur à entry_price.")
        if self.side == TradeSide.SELL and self.stop_loss <= self.entry_price:
            raise ValueError("Pour un SELL, stop_loss doit être strictement supérieur à entry_price.")


@dataclass(frozen=True, slots=True)
class DynamicSizingResult:
    """Résultat explicite séparant capital engagé, notionnel, perte frais inclus et liquidation."""

    accepted: bool
    quantity: Decimal = _ZERO
    applied_leverage: int = 1
    margin_used: Decimal = _ZERO
    notional_value: Decimal = _ZERO
    estimated_entry_fee: Decimal = _ZERO
    estimated_exit_fee: Decimal = _ZERO
    max_loss_with_fees: Decimal = _ZERO
    mmr_applied: Decimal = _ZERO
    estimated_liquidation_price: Decimal | None = None
    rejection_reason: str | None = None


def compute_dynamic_sizing(req: DynamicSizingRequest) -> DynamicSizingResult:
    """
    Calcule un dimensionnement sûr en `Decimal` (formule fermée exacte pour marge + frais).
    Garantit :
    - `1 USDT <= margin_used <= capital_max`
    - `margin_used + estimated_entry_fee <= available_balance`
    - `1 <= applied_leverage <= leverage_max` (plus petit entier sûr)
    - `notional_value == margin_used * applied_leverage`
    """
    if req.available_balance <= _ZERO:
        return DynamicSizingResult(accepted=False, rejection_reason="Solde disponible nul ou négatif.")

    risk_per_unit = abs(req.entry_price - req.stop_loss)
    if risk_per_unit <= _ZERO:
        return DynamicSizingResult(accepted=False, rejection_reason="Distance du Stop Loss nulle.")

    # Respecter un éventuel capital désiré inférieur fourni par TradePlan (pas de sur-engagement forcé).
    effective_capital_cap = (
        min(req.capital_max, req.desired_capital)
        if req.desired_capital is not None
        else req.capital_max
    )

    # 1. Quantité maximale autorisée par le budget de risque (frais aller-retour inclus).
    unit_loss_with_fees = (
        risk_per_unit
        + (req.entry_price * req.entry_fee_rate)
        + (req.stop_loss * req.exit_fee_rate)
    )
    qty_by_risk = req.max_risk_usdt / unit_loss_with_fees

    # 2. Formule fermée exacte : marge + frais_entrée <= available_balance ET marge <= effective_capital_cap.
    lev_max_dec = Decimal(req.leverage_max)
    max_notional_by_balance = req.available_balance / ((_ONE / lev_max_dec) + req.entry_fee_rate)
    max_notional_by_cap = effective_capital_cap * lev_max_dec
    qty_by_cap = min(max_notional_by_balance, max_notional_by_cap) / req.entry_price

    qty = min(qty_by_risk, qty_by_cap)
    if qty <= _ZERO:
        return DynamicSizingResult(accepted=False, rejection_reason="Quantité calculée nulle.")

    notional = qty * req.entry_price
    entry_fee = notional * req.entry_fee_rate
    exit_fee = qty * req.stop_loss * req.exit_fee_rate
    max_loss = (qty * risk_per_unit) + entry_fee + exit_fee

    # 3. Palier MMR déterminé sur le notionnel RÉEL final.
    mmr = _select_mmr(notional, req.mmr_tiers)

    # 4. Plus petit levier entier sûr dans [1, leverage_max].
    selected_lev: int | None = None
    selected_liq: Decimal | None = None
    selected_margin: Decimal = _ZERO

    for lev in range(1, req.leverage_max + 1):
        margin_needed = notional / Decimal(lev)
        if margin_needed > effective_capital_cap:
            continue
        if margin_needed + entry_fee > req.available_balance:
            continue

        liq_px = estimate_isolated_liquidation_price(
            side=req.side,
            entry_price=req.entry_price,
            leverage=lev,
            mmr=mmr,
        )
        if req.side == TradeSide.BUY:
            safe_limit = req.stop_loss * (_ONE - req.liquidation_safety_buffer_ratio)
            is_safe = liq_px < safe_limit
        else:
            safe_limit = req.stop_loss * (_ONE + req.liquidation_safety_buffer_ratio)
            is_safe = liq_px > safe_limit

        if is_safe:
            selected_lev = lev
            selected_liq = liq_px
            selected_margin = margin_needed
            break

    if selected_lev is None or selected_liq is None:
        return DynamicSizingResult(
            accepted=False,
            notional_value=notional,
            estimated_entry_fee=entry_fee,
            estimated_exit_fee=exit_fee,
            max_loss_with_fees=max_loss,
            mmr_applied=mmr,
            rejection_reason=(
                f"Aucun levier sûr dans [x1, x{req.leverage_max}] ne respecte la marge disponible, "
                "les frais d'entrée et la marge de sécurité entre le Stop Loss et la liquidation estimée."
            ),
        )

    if selected_margin < MIN_CAPITAL_USDT:
        return DynamicSizingResult(
            accepted=False,
            applied_leverage=selected_lev,
            margin_used=selected_margin,
            notional_value=notional,
            estimated_entry_fee=entry_fee,
            estimated_exit_fee=exit_fee,
            max_loss_with_fees=max_loss,
            mmr_applied=mmr,
            estimated_liquidation_price=selected_liq,
            rejection_reason=(
                f"Capital engagé ({selected_margin:.4f} USDT) inférieur au minimum fixe de "
                f"{MIN_CAPITAL_USDT} USDT."
            ),
        )

    return DynamicSizingResult(
        accepted=True,
        quantity=qty,
        applied_leverage=selected_lev,
        margin_used=selected_margin,
        notional_value=notional,
        estimated_entry_fee=entry_fee,
        estimated_exit_fee=exit_fee,
        max_loss_with_fees=max_loss,
        mmr_applied=mmr,
        estimated_liquidation_price=selected_liq,
    )


DEFAULT_SIZING_ENTRY_FEE_RATE: Decimal = Decimal("0.001")
DEFAULT_SIZING_EXIT_FEE_RATE: Decimal = Decimal("0.001")


def _to_dec(value: Any, name: str) -> Decimal:
    if isinstance(value, bool):
        raise ValueError(f"{name} ne peut pas être un booléen.")
    if isinstance(value, Decimal):
        dec = value
    else:
        dec = Decimal(str(value))
    if not dec.is_finite():
        raise ValueError(f"{name} doit être un nombre fini.")
    return dec


def compute_sizing_for_slot(
    *,
    slot_config: Any,
    trade_plan: Any,
    available_balance: Decimal | float | int | str,
    entry_fee_rate: Decimal = DEFAULT_SIZING_ENTRY_FEE_RATE,
    exit_fee_rate: Decimal = DEFAULT_SIZING_EXIT_FEE_RATE,
) -> DynamicSizingResult:
    """
    Point d'entrée commun Paper / OKX Demo autour de `compute_dynamic_sizing()`.

    Construit la `DynamicSizingRequest` à partir des mêmes paramètres (`capital_max`,
    `leverage_max`, `risk_type`, `risk_max`, `desired_capital`, `desired_risk_*`)
    sans jamais introduire de score artificiel ni de plafond notionnel caché.
    """
    avail_dec = _to_dec(available_balance, "available_balance")
    risk_type_raw = getattr(slot_config, "risk_type", None)
    risk_type_val = (
        risk_type_raw.value
        if hasattr(risk_type_raw, "value")
        else str(risk_type_raw or "").strip().upper()
    )

    desired_risk_pct = getattr(trade_plan, "desired_risk_pct", None)
    desired_risk_usdt = getattr(trade_plan, "desired_risk_usdt", None)
    desired_capital = getattr(trade_plan, "desired_capital", None)

    if risk_type_val == "PERCENTAGE":
        req_pct = (
            min(desired_risk_pct, slot_config.risk_max)
            if desired_risk_pct is not None
            else slot_config.risk_max
        )
        max_risk_usdt = avail_dec * _to_dec(req_pct, "risk_max") / Decimal("100")
    else:
        req_usdt = (
            min(desired_risk_usdt, slot_config.risk_max)
            if desired_risk_usdt is not None
            else slot_config.risk_max
        )
        max_risk_usdt = _to_dec(req_usdt, "risk_max")

    req = DynamicSizingRequest(
        side=trade_plan.side,
        entry_price=_to_dec(trade_plan.entry_price, "entry_price"),
        stop_loss=_to_dec(trade_plan.stop_loss, "stop_loss"),
        available_balance=avail_dec,
        capital_max=_to_dec(slot_config.capital_max, "capital_max"),
        max_risk_usdt=max_risk_usdt,
        leverage_max=int(slot_config.leverage_max),
        desired_capital=(
            _to_dec(desired_capital, "desired_capital")
            if desired_capital is not None
            else None
        ),
        entry_fee_rate=entry_fee_rate,
        exit_fee_rate=exit_fee_rate,
    )
    return compute_dynamic_sizing(req)
