from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from config.risk_profiles import RiskType
from core.models.slot_config import SlotConfig
from strategy.models import TradePlan


class CapitalFailureReason(str, Enum):
    """Raison structurée d'un échec d'admission en capital."""

    ZERO_BALANCE = "ZERO_BALANCE"
    INSUFFICIENT_CAPITAL = "INSUFFICIENT_CAPITAL"


@dataclass(slots=True)
class CapitalException(ValueError):
    """
    Exception levée par le RiskManager lorsque le capital du compte ne permet
    pas de respecter la configuration de la position demandée.

    Structurez pour être consommé sans parsing fragile par les couches
    supérieures (orchestrateur, Telegram).
    """

    reason: CapitalFailureReason
    symbol: str
    balance: float
    required_capital: float | None = None
    message: str | None = None

    def __str__(self) -> str:
        if self.message is not None:
            return self.message
        if self.reason is CapitalFailureReason.ZERO_BALANCE:
            return f"[{self.symbol}] Solde du compte invalide."
        return f"[{self.symbol}] Capital maximal invalide."


class RiskManager:
    """
    Responsable de la gestion du risque.

    Responsabilités :
    - Vérifier qu'un Trade Plan est valide.
    - Vérifier les paramètres de risque à partir de SlotConfig.
    - Calculer la quantité à acheter/vendre et le levier effectif.
    """

    def validate(
        self,
        *,
        trade_plan: TradePlan,
    ) -> bool:
        """
        Vérifie qu'un Trade Plan est valide.
        """

        return (
            trade_plan.risk_per_unit > 0
            and trade_plan.reward_risk_ratio > 0
        )

    def calculate_leverage(
        self,
        *,
        slot_config: SlotConfig,
        trade_plan: TradePlan,
    ) -> int:
        """
        Calcule le levier effectif à appliquer en respectant le plafond leverage_max.
        """

        symbol = slot_config.asset_symbol

        if trade_plan.requested_leverage is not None:
            if trade_plan.requested_leverage <= 0:
                raise ValueError(
                    f"[{symbol}] Le levier doit être supérieur à zéro."
                )
            applied_leverage = min(
                trade_plan.requested_leverage,
                slot_config.leverage_max,
            )
        else:
            applied_leverage = slot_config.leverage_max

        if applied_leverage <= 0:
            raise ValueError(
                f"[{symbol}] Le levier doit être supérieur à zéro."
            )

        return applied_leverage

    def calculate_quantity(
        self,
        *,
        slot_config: SlotConfig,
        trade_plan: TradePlan,
        account_balance: float,
    ) -> tuple[float, int]:
        """
        Calcule la quantité maximale à acheter/vendre
        et le levier effectif en fonction de SlotConfig et TradePlan.

        Retourne un tuple : (quantity, applied_leverage)
        """

        symbol = slot_config.asset_symbol

        if account_balance <= 0:
            raise CapitalException(
                reason=CapitalFailureReason.ZERO_BALANCE,
                symbol=symbol,
                balance=account_balance,
                required_capital=None,
            )

        if trade_plan.entry_price <= 0:
            raise ValueError(
                f"[{symbol}] Prix d'entrée invalide."
            )

        if trade_plan.risk_per_unit <= 0:
            raise ValueError(
                f"[{symbol}] Risque par unité invalide."
            )

        # ==========================================================
        # 1. Capital Effectif
        # ==========================================================
        if trade_plan.desired_capital is not None:
            if trade_plan.desired_capital <= 0:
                raise ValueError(
                    f"[{symbol}] Capital désiré invalide."
                )
            chosen_capital = trade_plan.desired_capital
            required_capital = min(chosen_capital, slot_config.capital_max)
        else:
            # capital_max remains a ceiling.  In the absence of an explicit
            # requested capital, the position is sized from the available
            # balance as before and therefore cannot be refused solely
            # because the ceiling is higher than that balance.
            chosen_capital = account_balance
            required_capital = None

        if required_capital is not None and account_balance < required_capital:
            raise CapitalException(
                reason=CapitalFailureReason.INSUFFICIENT_CAPITAL,
                symbol=symbol,
                balance=account_balance,
                required_capital=required_capital,
            )

        effective_capital = min(chosen_capital, slot_config.capital_max, account_balance)

        # ==========================================================
        # 2. Risque Effectif
        # ==========================================================
        if slot_config.risk_type == RiskType.PERCENTAGE:
            if trade_plan.desired_risk_pct is not None:
                if trade_plan.desired_risk_pct <= 0:
                    raise ValueError(
                        f"[{symbol}] Le risque doit être supérieur à zéro."
                    )
                requested_risk_pct = trade_plan.desired_risk_pct
            else:
                requested_risk_pct = slot_config.risk_max

            effective_risk_pct = min(
                requested_risk_pct,
                slot_config.risk_max,
            )

            if effective_risk_pct <= 0:
                raise ValueError(
                    f"[{symbol}] Le risque doit être supérieur à zéro."
                )

            effective_risk_usdt = (
                account_balance * (effective_risk_pct / 100)
            )

        elif slot_config.risk_type == RiskType.FIXED:
            if trade_plan.desired_risk_usdt is not None:
                if trade_plan.desired_risk_usdt <= 0:
                    raise ValueError(
                        f"[{symbol}] Le risque doit être supérieur à zéro."
                    )
                requested_risk_usdt = trade_plan.desired_risk_usdt
            else:
                requested_risk_usdt = slot_config.risk_max

            effective_risk_usdt = min(
                requested_risk_usdt,
                slot_config.risk_max,
            )

            if effective_risk_usdt <= 0:
                raise ValueError(
                    f"[{symbol}] Le risque doit être supérieur à zéro."
                )

        else:
            raise ValueError(
                f"[{symbol}] Type de risque non supporté : {slot_config.risk_type}"
            )

        # ==========================================================
        # 3. Levier Effectif
        # ==========================================================
        applied_leverage = self.calculate_leverage(
            slot_config=slot_config,
            trade_plan=trade_plan,
        )

        # ==========================================================
        # 4. Quantité par Risque et par Capital
        # ==========================================================
        quantity_by_risk = (
            effective_risk_usdt / trade_plan.risk_per_unit
        )

        max_quantity = (
            effective_capital * applied_leverage
        ) / trade_plan.entry_price

        quantity = min(
            quantity_by_risk,
            max_quantity,
        )

        if quantity <= 0:
            raise ValueError(
                f"[{symbol}] Quantité calculée invalide."
            )

        return quantity, applied_leverage
