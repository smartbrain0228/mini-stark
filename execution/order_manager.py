from __future__ import annotations

from typing import TYPE_CHECKING, Any

from config.trading_mode import TradingEnvironment
from strategy.models import TradePlan

if TYPE_CHECKING:
    from core.models.slot import Slot


class OrderManager:
    """
    Responsable des ordres d'exécution Bybit V5.

    Délègue les opérations au FuturesGateway approprié selon le trading_mode du Slot (DEMO vs LIVE).
    Garantit par invariant de sécurité qu'un slot DEMO ne peut jamais atteindre la passerelle LIVE.
    """

    def __init__(
        self,
        futures_gateway: Any | None = None,
        *,
        demo_gateway: Any | None = None,
        live_gateway: Any | None = None,
    ) -> None:
        self._default_gateway = futures_gateway
        self._demo_gateway = demo_gateway or futures_gateway
        self._live_gateway = live_gateway or futures_gateway

    def get_gateway_for_slot(self, slot: Slot | None) -> Any:
        """
        Résout et valide de façon déterministe la passerelle Futures pour un slot donné.
        """
        if slot is None:
            if self._default_gateway is not None:
                return self._default_gateway
            raise RuntimeError("Aucune passerelle Futures par défaut n'est configurée dans OrderManager.")

        if slot.trading_mode == TradingEnvironment.DEMO:
            gw = self._demo_gateway
        elif slot.trading_mode == TradingEnvironment.LIVE:
            gw = self._live_gateway
        else:
            raise ValueError(f"[{slot.slot_id}] TradingEnvironment non supporté : {slot.trading_mode}")

        if gw is None:
            raise RuntimeError(f"[{slot.slot_id}] Aucune passerelle configurée pour {slot.trading_mode.value}")

        # Invariant de sécurité défensif obligatoire
        if slot.trading_mode == TradingEnvironment.DEMO and not gw.is_demo:
            raise RuntimeError(f"VIOLATION DE SECURITE : Slot DEMO {slot.slot_id} routé vers passerelle LIVE !")
        if slot.trading_mode == TradingEnvironment.LIVE and gw.is_demo:
            raise RuntimeError(f"VIOLATION DE SECURITE : Slot LIVE {slot.slot_id} routé vers passerelle DEMO !")

        return gw

    def _resolve_gateway(
        self,
        slot: Slot | None,
        gateway: Any | None,
    ) -> Any:
        """Résout et valide la passerelle cible pour une opération."""
        if gateway is not None:
            if slot is not None:
                if slot.trading_mode == TradingEnvironment.DEMO and not gateway.is_demo:
                    raise RuntimeError(f"VIOLATION DE SECURITE : Slot DEMO {slot.slot_id} routé vers passerelle LIVE !")
                if slot.trading_mode == TradingEnvironment.LIVE and gateway.is_demo:
                    raise RuntimeError(f"VIOLATION DE SECURITE : Slot LIVE {slot.slot_id} routé vers passerelle DEMO !")
            return gateway
        return self.get_gateway_for_slot(slot)

    async def open_position(
        self,
        *,
        slot: Slot | None = None,
        gateway: Any | None = None,
        symbol: str,
        quantity: float,
        trade_plan: TradePlan,
        leverage: int,
    ) -> dict:
        """
        Ouvre une position sur la passerelle Futures associée au slot.
        """
        if quantity <= 0:
            raise ValueError(f"[{symbol}] Quantité invalide.")

        if leverage <= 0:
            raise ValueError(f"[{symbol}] Levier invalide.")

        if trade_plan.entry_price <= 0:
            raise ValueError(f"[{symbol}] Prix d'entrée invalide.")

        if trade_plan.stop_loss <= 0:
            raise ValueError(f"[{symbol}] Stop Loss invalide.")

        if trade_plan.take_profit <= 0:
            raise ValueError(f"[{symbol}] Take Profit invalide.")

        target_gw = self._resolve_gateway(slot, gateway)

        await target_gw.change_leverage(
            symbol=symbol,
            leverage=leverage,
        )

        return await target_gw.create_order(
            symbol=symbol,
            side=trade_plan.side.value,
            quantity=quantity,
            price=trade_plan.entry_price,
            stop_loss=trade_plan.stop_loss,
            take_profit=trade_plan.take_profit,
        )

    async def modify_stop_loss(
        self,
        *,
        slot: Slot | None = None,
        gateway: Any | None = None,
        symbol: str,
        stop_loss: float,
    ) -> dict:
        """
        Modifie le Stop Loss d'une position ouverte.
        """
        if stop_loss <= 0:
            raise ValueError(f"[{symbol}] Stop Loss invalide.")

        target_gw = self._resolve_gateway(slot, gateway)

        return await target_gw.modify_stop_loss(
            symbol=symbol,
            stop_loss=stop_loss,
        )

    async def modify_take_profit(
        self,
        *,
        slot: Slot | None = None,
        gateway: Any | None = None,
        symbol: str,
        take_profit: float,
    ) -> dict:
        """
        Modifie le Take Profit d'une position ouverte.
        """
        if take_profit <= 0:
            raise ValueError(f"[{symbol}] Take Profit invalide.")

        target_gw = self._resolve_gateway(slot, gateway)

        return await target_gw.modify_take_profit(
            symbol=symbol,
            take_profit=take_profit,
        )

    async def close_position(
        self,
        *,
        slot: Slot | None = None,
        gateway: Any | None = None,
        symbol: str,
        quantity: float,
        side: str,
    ) -> dict:
        """
        Ferme une position.
        """
        if quantity <= 0:
            raise ValueError(f"[{symbol}] Quantité invalide.")

        target_gw = self._resolve_gateway(slot, gateway)

        return await target_gw.close_position(
            symbol=symbol,
            quantity=quantity,
            side=side,
        )

    async def cancel_order(
        self,
        *,
        slot: Slot | None = None,
        gateway: Any | None = None,
        symbol: str,
        order_id: int,
    ) -> dict:
        """
        Annule un ordre.
        """
        target_gw = self._resolve_gateway(slot, gateway)

        return await target_gw.cancel_order(
            symbol=symbol,
            order_id=order_id,
        )

    async def get_execution_summary(
        self,
        *,
        slot: Slot | None = None,
        gateway: Any | None = None,
        symbol: str,
        order_id: str | None = None,
    ) -> dict:
        """
        Récupère en lecture seule les détails d'exécution confirmés sur l'exchange cible.
        """
        target_gw = self._resolve_gateway(slot, gateway)
        if not hasattr(target_gw, "get_order_execution_summary"):
            return {
                "order_id": order_id,
                "avg_price": None,
                "executed_qty": None,
                "fees": None,
                "closed_pnl": None,
                "exec_time": None,
                "confirmed": False,
            }
        return await target_gw.get_order_execution_summary(
            symbol=symbol,
            order_id=order_id,
        )