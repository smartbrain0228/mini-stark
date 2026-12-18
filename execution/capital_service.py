"""
execution/capital_service.py

Service de consultation READ-ONLY du capital pour Telegram.

Responsabilité unique :
Fournir un snapshot instantané et statique de l'état du capital,
des allocations des slots, des positions ouvertes et du PnL via
`ExchangeExecutionInterface.get_account_snapshot()` (OKX Demo) ou le moteur
virtuel `PaperExecutionEngine` (PAPER), tout en maintenant `LIVE` verrouillé.
Ne prend aucune décision de trading et n'effectue aucune modification.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import logging
from typing import TYPE_CHECKING, Any

from config.trading_mode import TradingEnvironment
from core.slot_orchestrator import SlotRuntimeState
from execution.exchange_interface import ExchangeExecutionInterface
from strategy.models import TradeStatus

if TYPE_CHECKING:
    from core.slot_orchestrator import SlotOrchestrator
    from execution.position_manager import PositionManager
    from storage.trades import TradeRepository

logger = logging.getLogger(__name__)


@dataclass(slots=True, frozen=True)
class CapitalReportData:
    """
    Structure de données immuable représentant le snapshot du capital à l'instant T.
    """

    environment: TradingEnvironment
    total_balance: float | None
    exchange_available_balance: float | None
    capital_occupied: float
    capital_engaged: float
    capital_unengaged: float
    capital_outside_allocation: float | None
    realized_pnl: float | None
    unrealized_pnl: float | None
    total_pnl: float | None
    open_positions_count: int
    active_slots_count: int
    exchange_status_ok: bool
    error_message: str | None
    generated_at: datetime
    capital_allocated: float = 0.0
    capital_max_total: float = 0.0
    total_slots_count: int = 0


class CapitalReportService:
    """
    Service Read-Only générant le rapport de capital instantané (OKX Demo / Paper isolé).
    """

    def __init__(
        self,
        *,
        orchestrator: SlotOrchestrator,
        position_manager: PositionManager,
        trade_repository: TradeRepository,
        exchange_adapter: ExchangeExecutionInterface | None = None,
        demo_gateway: Any | None = None,
        live_gateway: Any | None = None,
    ) -> None:
        self._orchestrator = orchestrator
        self._positions = position_manager
        self._trades_repo = trade_repository

        resolved_adapter = exchange_adapter
        if resolved_adapter is None and isinstance(demo_gateway, ExchangeExecutionInterface):
            resolved_adapter = demo_gateway
        if resolved_adapter is None:
            resolved_adapter = getattr(orchestrator, "exchange_adapter", None)

        self._demo_adapter: ExchangeExecutionInterface | None = resolved_adapter
        self._demo_gateway: Any | None = demo_gateway or getattr(resolved_adapter, "gateway", None)
        self._live_gateway: Any | None = live_gateway

    def set_exchange_adapter(self, adapter: ExchangeExecutionInterface | None) -> None:
        self._demo_adapter = adapter
        if adapter is not None and self._demo_gateway is None:
            self._demo_gateway = getattr(adapter, "gateway", None)

    async def get_capital_report(
        self,
        environment: TradingEnvironment = TradingEnvironment.DEMO,
    ) -> CapitalReportData:
        """
        Collecte l'ensemble des données d'allocation et de solde pour l'environnement demandé
        sans jamais mélanger PAPER, DEMO et LIVE.
        """
        now = datetime.now(timezone.utc)

        # 1. Calcul du Capital Alloué par les slots actifs du mode concerné
        loaded_slots = self._orchestrator.get_loaded_slots()
        all_env_slots = [
            ctx
            for ctx in loaded_slots.values()
            if ctx.slot.trading_mode == environment
        ]
        total_slots_count = len(all_env_slots)
        capital_max_total = sum(float(ctx.config.capital_max) for ctx in all_env_slots)

        active_slots = [
            ctx
            for ctx in all_env_slots
            if ctx.state
            in (
                SlotRuntimeState.WAITING_DATA,
                SlotRuntimeState.RUNNING,
                SlotRuntimeState.STOP_PENDING,
            )
        ]
        capital_allocated = sum(float(ctx.config.capital_max) for ctx in active_slots)
        capital_occupied = capital_allocated
        active_slots_count = len(active_slots)

        # ------------------------------------------------------------------
        # Branche PAPER : 100 % locale (aucun appel réseau OKX)
        # ------------------------------------------------------------------
        if environment == TradingEnvironment.PAPER:
            paper_engine = getattr(self._orchestrator, "_paper_engine", None)
            if paper_engine is None:
                return CapitalReportData(
                    environment=environment,
                    total_balance=None,
                    exchange_available_balance=None,
                    capital_occupied=capital_occupied,
                    capital_engaged=0.0,
                    capital_unengaged=capital_occupied,
                    capital_outside_allocation=None,
                    realized_pnl=None,
                    unrealized_pnl=None,
                    total_pnl=None,
                    open_positions_count=0,
                    active_slots_count=active_slots_count,
                    exchange_status_ok=False,
                    error_message="PaperExecutionEngine non configuré",
                    generated_at=now,
                    capital_allocated=capital_allocated,
                    capital_max_total=capital_max_total,
                    total_slots_count=total_slots_count,
                )

            bal = paper_engine.get_balance()
            paper_repo = getattr(paper_engine, "_repository", None)
            open_paper = paper_repo.open_positions() if paper_repo is not None else ()
            engaged = float(bal.reserved_margin or Decimal("0"))
            base_eq = bal.initial_balance + bal.realized_pnl - bal.fees
            tot_bal = float(base_eq)
            avail_bal = float(
                bal.available_balance
                if bal.available_balance is not None
                else (base_eq - bal.reserved_margin)
            )
            rpnl = float(bal.realized_pnl or Decimal("0"))
            return CapitalReportData(
                environment=environment,
                total_balance=tot_bal,
                exchange_available_balance=avail_bal,
                capital_occupied=capital_occupied,
                capital_engaged=engaged,
                capital_unengaged=max(0.0, capital_occupied - engaged),
                capital_outside_allocation=max(0.0, tot_bal - capital_occupied),
                realized_pnl=rpnl,
                unrealized_pnl=0.0,
                total_pnl=rpnl,
                open_positions_count=len(open_paper),
                active_slots_count=active_slots_count,
                exchange_status_ok=True,
                error_message=None,
                generated_at=now,
                capital_allocated=capital_allocated,
                capital_max_total=capital_max_total,
                total_slots_count=total_slots_count,
            )

        # ------------------------------------------------------------------
        # Branche LIVE : strictement désactivée (zéro appel réseau)
        # ------------------------------------------------------------------
        if environment == TradingEnvironment.LIVE:
            return CapitalReportData(
                environment=environment,
                total_balance=None,
                exchange_available_balance=None,
                capital_occupied=capital_occupied,
                capital_engaged=0.0,
                capital_unengaged=capital_occupied,
                capital_outside_allocation=None,
                realized_pnl=None,
                unrealized_pnl=None,
                total_pnl=None,
                open_positions_count=0,
                active_slots_count=active_slots_count,
                exchange_status_ok=False,
                error_message="Mode LIVE désactivé (ENABLE_LIVE_TRADING=False)",
                generated_at=now,
                capital_allocated=capital_allocated,
                capital_max_total=capital_max_total,
                total_slots_count=total_slots_count,
            )

        # ------------------------------------------------------------------
        # Branche DEMO : lecture OKX Demo via ExchangeExecutionInterface
        # ------------------------------------------------------------------
        open_trades = [
            t
            for t in self._positions.all()
            if t.slot.trading_mode == TradingEnvironment.DEMO and t.status == TradeStatus.OPEN
        ]
        open_positions_count = len(open_trades)

        capital_engaged = 0.0
        for trade in open_trades:
            leverage = (
                int(trade.leverage_profile.value)
                if (trade.leverage_profile and trade.leverage_profile.value > 0)
                else 1
            )
            notional = float(trade.quantity) * float(trade.entry_price)
            capital_engaged += notional / leverage

        capital_unengaged = max(0.0, capital_occupied - capital_engaged)

        total_balance: float | None = None
        exchange_available_balance: float | None = None
        unrealized_pnl: float | None = None
        capital_outside_allocation: float | None = None
        exchange_status_ok = True
        error_message: str | None = None

        adapter = self._demo_adapter or getattr(self._orchestrator, "exchange_adapter", None)
        gateway = self._demo_gateway or getattr(adapter, "gateway", None)

        if adapter is None and gateway is None:
            exchange_status_ok = False
            error_message = "Adaptateur OKX Demo non initialisé (mode PAPER actif)"
        else:
            try:
                if adapter is not None and hasattr(adapter, "get_account_snapshot"):
                    snap = await adapter.get_account_snapshot(currency="USDT")
                    bal_dec = (
                        snap.cash_balance
                        if snap.cash_balance is not None
                        else (snap.currency_equity or snap.total_equity or Decimal("0"))
                    )
                    avail_dec = (
                        snap.available_balance
                        if snap.available_balance is not None
                        else Decimal("0")
                    )
                    upl_dec = (
                        snap.unrealized_pnl
                        if snap.unrealized_pnl is not None
                        else Decimal("0")
                    )
                    total_balance = float(bal_dec)
                    exchange_available_balance = float(avail_dec)
                    unrealized_pnl = float(upl_dec)
                elif gateway is not None and hasattr(gateway, "get_account_balance"):
                    bal_dict = await gateway.get_account_balance(asset="USDT")
                    if isinstance(bal_dict, dict):
                        bal_raw = (
                            bal_dict.get("cash_balance")
                            if bal_dict.get("cash_balance") is not None
                            else (
                                bal_dict.get("currency_equity")
                                or bal_dict.get("total_equity")
                                or 0.0
                            )
                        )
                        total_balance = float(bal_raw)
                        exchange_available_balance = float(
                            bal_dict.get("available_balance") or 0.0
                        )
                        unrealized_pnl = float(bal_dict.get("unrealized_pnl") or 0.0)
                    else:
                        total_balance = float(bal_dict)
                        exchange_available_balance = float(bal_dict)
                        unrealized_pnl = 0.0

                if total_balance is not None:
                    capital_outside_allocation = max(0.0, total_balance - capital_occupied)
            except Exception as exc:
                exchange_status_ok = False
                error_message = f"OKX Demo inaccessible ({exc.__class__.__name__})"
                logger.warning("[CapitalReportService] Erreur lecture compte OKX Demo : %s", exc)

        realized_pnl: float | None = None
        try:
            realized_pnl = await self._trades_repo.get_realized_pnl(trading_mode=environment)
        except Exception as exc:
            logger.warning("[CapitalReportService] Erreur lecture PnL réalisé : %s", exc)

        total_pnl: float | None = None
        if realized_pnl is not None and unrealized_pnl is not None:
            total_pnl = realized_pnl + unrealized_pnl
        elif realized_pnl is not None:
            total_pnl = realized_pnl

        return CapitalReportData(
            environment=environment,
            total_balance=total_balance,
            exchange_available_balance=exchange_available_balance,
            capital_occupied=capital_occupied,
            capital_engaged=capital_engaged,
            capital_unengaged=capital_unengaged,
            capital_outside_allocation=capital_outside_allocation,
            realized_pnl=realized_pnl,
            unrealized_pnl=unrealized_pnl,
            total_pnl=total_pnl,
            open_positions_count=open_positions_count,
            active_slots_count=active_slots_count,
            exchange_status_ok=exchange_status_ok,
            error_message=error_message,
            generated_at=now,
            capital_allocated=capital_allocated,
            capital_max_total=capital_max_total,
            total_slots_count=total_slots_count,
        )
