"""
core/read_service.py

Couche de lecture commune (Read-Only) pour PAPER, DEMO et LIVE (Lot E3-B).
- Fournit des DTOs immuables (@dataclass(frozen=True, slots=True)) normalisés.
- Isole strictement les 3 environnements via PaperReadAdapter, DemoReadAdapter et LiveReadAdapter.
- Ne modifie aucun solde, aucune position, aucun ordre et n'envoie jamais d'ordre réel.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import logging
from typing import Any

from config.trading_mode import TradingEnvironment
from core.slot_registry import get_slots
from strategy.models import TradeStatus

logger = logging.getLogger(__name__)


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _ensure_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _to_decimal(val: Any) -> Decimal | None:
    if val is None:
        return None
    if isinstance(val, Decimal):
        return val
    return Decimal(str(val))


# ==============================================================================
# DTOs Immuables Normalisés
# ==============================================================================


@dataclass(frozen=True, slots=True)
class AccountSummaryDTO:
    environment: TradingEnvironment
    initial_balance: Decimal | None
    total_balance: Decimal | None
    available_balance: Decimal | None
    reserved_margin: Decimal | None
    realized_pnl: Decimal | None
    unrealized_pnl: Decimal | None
    total_fees: Decimal | None
    equity: Decimal | None
    source_ok: bool
    updated_at: datetime
    error_message: str | None = None
    is_quarantined: bool = False
    is_incomplete: bool = False
    incomplete_fields: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class SlotOverviewDTO:
    slot_id: str
    environment: TradingEnvironment
    state: str
    symbol: str | None
    strategy: str | None
    execution_mode: str | None
    capital_max: Decimal | None
    open_positions_count: int
    pending_orders_count: int


@dataclass(frozen=True, slots=True)
class OrderDTO:
    order_id: str
    slot_id: str
    environment: TradingEnvironment
    symbol: str
    side: str
    status: str
    requested_price: Decimal | None
    filled_price: Decimal | None
    quantity: Decimal
    leverage: int
    stop_loss: Decimal | None
    take_profit: Decimal | None
    created_at: datetime


@dataclass(frozen=True, slots=True)
class PositionDTO:
    position_id: str
    trade_id: str
    slot_id: str
    environment: TradingEnvironment
    exchange: str
    symbol: str
    side: str
    entry_price: Decimal
    mark_price: Decimal | None
    quantity: Decimal
    leverage: int
    margin: Decimal | None
    stop_loss: Decimal
    take_profit: Decimal
    unrealized_pnl: Decimal | None
    fees: Decimal | None
    opened_at: datetime | None
    is_price_stale: bool = False
    incomplete_fields: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class TradeJournalEntryDTO:
    trade_id: str
    slot_id: str
    environment: TradingEnvironment
    exchange: str
    symbol: str
    side: str
    entry_price: Decimal
    exit_price: Decimal | None
    quantity: Decimal
    fees: Decimal | None
    gross_pnl: Decimal | None
    net_pnl: Decimal | None
    opened_at: datetime | None
    closed_at: datetime | None
    trade_duration_sec: float | None
    exit_reason: str | None
    result: str | None
    strategy: str | None = None
    leverage: int | None = None
    incomplete_fields: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class EnvironmentSnapshotDTO:
    environment: TradingEnvironment
    summary: AccountSummaryDTO
    slots: tuple[SlotOverviewDTO, ...]
    pending_orders: tuple[OrderDTO, ...]
    open_positions: tuple[PositionDTO, ...]
    closed_journal: tuple[TradeJournalEntryDTO, ...]
    source_ok: bool
    updated_at: datetime
    error_message: str | None = None


# ==============================================================================
# Adaptateur PAPER (100% local, zéro gateway, zéro Supabase)
# ==============================================================================


class PaperReadAdapter:
    """Adaptateur en lecture seule exclusivement pour l'environnement PAPER."""

    def __init__(
        self,
        *,
        paper_repository: Any,
        paper_engine: Any,
        price_cache: Any | None = None,
        orchestrator: Any | None = None,
    ) -> None:
        self._repo = paper_repository
        self._engine = paper_engine
        self._price_cache = price_cache
        self._orchestrator = orchestrator

    def _resolve_mark_price(self, symbol: str) -> tuple[Decimal | None, bool]:
        if self._price_cache is None:
            return None, True
        entry = self._price_cache.get_price(symbol, market_type="FUTURES", max_age_ms=15_000)
        if entry is not None:
            return _to_decimal(entry.last), False
        # Vérifier s'il existe un prix périmé sans le masquer
        raw_entry = getattr(self._price_cache, "_entries", {}).get(("FUTURES", symbol.upper()))
        if raw_entry is not None:
            return _to_decimal(raw_entry.last), True
        return None, True

    async def get_account_summary(self) -> AccountSummaryDTO:
        now = _utc_now()
        quarantined = bool(getattr(self._repo, "is_quarantined", False))
        q_reason = getattr(self._repo, "quarantine_reason", None)
        if quarantined:
            return AccountSummaryDTO(
                environment=TradingEnvironment.PAPER,
                initial_balance=None,
                total_balance=None,
                available_balance=None,
                reserved_margin=None,
                realized_pnl=None,
                unrealized_pnl=None,
                total_fees=None,
                equity=None,
                source_ok=False,
                error_message=q_reason or "Compte Paper en quarantaine.",
                is_quarantined=True,
                is_incomplete=True,
                incomplete_fields=("all",),
                updated_at=now,
            )

        bal = self._repo.balance()
        open_pos = self._repo.open_positions()
        total_unrealized = Decimal("0")
        incomplete: list[str] = []
        has_all_marks = True

        for pos in open_pos:
            mark_px, _ = self._resolve_mark_price(pos.symbol)
            if mark_px is None:
                has_all_marks = False
            else:
                total_unrealized += self._engine.unrealized_pnl(pos, mark_px)

        unrealized_out: Decimal | None = total_unrealized if (not open_pos or has_all_marks) else None
        if unrealized_out is None:
            incomplete.append("unrealized_pnl")

        # Calcul local en Decimal sans muter VirtualBalance
        # VirtualBalance.realized_pnl est brut ; VirtualBalance.fees cumule les frais des positions
        # clôturées et les frais d'entrée des positions encore ouvertes.
        # Pour exposer un realized_pnl net cohérent avec DEMO/LIVE sans déduire deux fois les frais
        # de l'equity, on retranche uniquement les frais associés aux positions clôturées.
        open_pos_fees = sum((pos.fees for pos in open_pos), Decimal("0"))
        closed_fees = max(Decimal("0"), bal.fees - open_pos_fees)
        net_realized_pnl = bal.realized_pnl - closed_fees
        base_equity = bal.initial_balance + bal.realized_pnl - bal.fees
        equity_out = base_equity + (unrealized_out if unrealized_out is not None else Decimal("0"))
        available_out = equity_out - bal.reserved_margin

        return AccountSummaryDTO(
            environment=TradingEnvironment.PAPER,
            initial_balance=bal.initial_balance,
            total_balance=base_equity,
            available_balance=available_out,
            reserved_margin=bal.reserved_margin,
            realized_pnl=net_realized_pnl,
            unrealized_pnl=unrealized_out,
            total_fees=bal.fees,
            equity=equity_out,
            source_ok=True,
            is_incomplete=bool(incomplete),
            incomplete_fields=tuple(incomplete),
            updated_at=_ensure_utc(bal.updated_at) or now,
        )

    async def get_slots(self) -> tuple[SlotOverviewDTO, ...]:
        pending = self._repo.pending_orders()
        open_pos = self._repo.open_positions()
        out: list[SlotOverviewDTO] = []

        for slot in get_slots(TradingEnvironment.PAPER):
            ctx = self._orchestrator.get_slot_context(slot.slot_id) if self._orchestrator is not None else None
            state = (
                getattr(ctx.state, "value", str(ctx.state))
                if ctx is not None
                else "UNCONFIGURED"
            )
            cfg = ctx.config if ctx is not None else None
            strategy_name = (
                cfg.strategy.name if (cfg is not None and hasattr(cfg.strategy, "name")) else None
            )
            exec_mode = (
                cfg.execution_mode.value if (cfg is not None and hasattr(cfg.execution_mode, "value")) else None
            )
            out.append(
                SlotOverviewDTO(
                    slot_id=slot.slot_id,
                    environment=TradingEnvironment.PAPER,
                    state=state,
                    symbol=cfg.asset_symbol if cfg is not None else None,
                    strategy=strategy_name,
                    execution_mode=exec_mode,
                    capital_max=_to_decimal(cfg.capital_max) if cfg is not None else None,
                    open_positions_count=sum(1 for p in open_pos if p.slot_id == slot.slot_id),
                    pending_orders_count=sum(1 for o in pending if o.slot_id == slot.slot_id),
                )
            )
        return tuple(out)

    async def get_pending_orders(self) -> tuple[OrderDTO, ...]:
        return tuple(
            OrderDTO(
                order_id=o.id,
                slot_id=o.slot_id,
                environment=TradingEnvironment.PAPER,
                symbol=o.symbol,
                side=o.side.value,
                status=o.status.value,
                requested_price=o.requested_price,
                filled_price=o.filled_price,
                quantity=o.quantity,
                leverage=o.leverage,
                stop_loss=o.stop_loss,
                take_profit=o.take_profit,
                created_at=_ensure_utc(o.created_at) or _utc_now(),
            )
            for o in self._repo.pending_orders()
        )

    async def get_open_positions(self) -> tuple[PositionDTO, ...]:
        out: list[PositionDTO] = []
        for p in self._repo.open_positions():
            mark_px, is_stale = self._resolve_mark_price(p.symbol)
            upnl = self._engine.unrealized_pnl(p, mark_px) if mark_px is not None else None
            inc: list[str] = []
            if mark_px is None:
                inc.extend(["mark_price", "unrealized_pnl"])
            out.append(
                PositionDTO(
                    position_id=p.id,
                    trade_id=p.trade_id,
                    slot_id=p.slot_id,
                    environment=TradingEnvironment.PAPER,
                    exchange=p.exchange,
                    symbol=p.symbol,
                    side=p.side.value,
                    entry_price=p.entry_price,
                    mark_price=mark_px,
                    quantity=p.quantity,
                    leverage=p.leverage,
                    margin=p.margin,
                    stop_loss=p.stop_loss,
                    take_profit=p.take_profit,
                    unrealized_pnl=upnl,
                    fees=p.fees,
                    opened_at=_ensure_utc(p.opened_at),
                    is_price_stale=is_stale,
                    incomplete_fields=tuple(inc),
                )
            )
        return tuple(out)

    async def get_closed_journal(self, *, limit: int = 100) -> tuple[TradeJournalEntryDTO, ...]:
        if hasattr(self._repo, "query_trade_journal"):
            rows = await self._repo.query_trade_journal(limit=limit)
            return tuple(
                TradeJournalEntryDTO(
                    trade_id=str(r["trade_id"]),
                    slot_id=str(r["slot_id"]),
                    environment=TradingEnvironment.PAPER,
                    exchange=str(r["exchange"]),
                    symbol=str(r["symbol"]),
                    side=str(r["side"]),
                    entry_price=Decimal(str(r["entry_price"])),
                    exit_price=_to_decimal(r["exit_price"]),
                    quantity=Decimal(str(r["quantity"])),
                    fees=_to_decimal(r["total_fees"]),
                    gross_pnl=_to_decimal(r["gross_pnl"]),
                    net_pnl=_to_decimal(r["net_pnl"]),
                    opened_at=datetime.fromisoformat(r["opened_at"]).astimezone(timezone.utc),
                    closed_at=datetime.fromisoformat(r["closed_at"]).astimezone(timezone.utc),
                    trade_duration_sec=float(r["trade_duration_sec"]),
                    exit_reason=str(r["exit_reason"]),
                    result=str(r["result"]),
                    strategy=str(r["strategy"]) if r.get("strategy") else None,
                    leverage=int(r["leverage"]) if r.get("leverage") is not None else None,
                )
                for r in rows
            )

        closed = sorted(
            self._repo.closed_positions(),
            key=lambda p: p.closed_at or p.opened_at,
            reverse=True,
        )[:limit]
        out: list[TradeJournalEntryDTO] = []
        for p in closed:
            net = p.realized_pnl
            res = (
                "WIN" if (net is not None and net > Decimal("0"))
                else ("LOSS" if (net is not None and net < Decimal("0")) else ("BREAKEVEN" if net is not None else None))
            )
            dur = (p.closed_at - p.opened_at).total_seconds() if (p.closed_at and p.opened_at) else None
            out.append(
                TradeJournalEntryDTO(
                    trade_id=p.trade_id,
                    slot_id=p.slot_id,
                    environment=TradingEnvironment.PAPER,
                    exchange=p.exchange,
                    symbol=p.symbol,
                    side=p.side.value,
                    entry_price=p.entry_price,
                    exit_price=p.exit_price,
                    quantity=p.quantity,
                    fees=p.fees,
                    gross_pnl=p.gross_pnl,
                    net_pnl=net,
                    opened_at=_ensure_utc(p.opened_at),
                    closed_at=_ensure_utc(p.closed_at),
                    trade_duration_sec=dur,
                    exit_reason=p.exit_reason.value if p.exit_reason else None,
                    result=res,
                    strategy=p.strategy or None,
                    leverage=int(p.leverage) if p.leverage is not None else None,
                )
            )
        return tuple(out)

    async def get_snapshot(self, *, journal_limit: int = 100) -> EnvironmentSnapshotDTO:
        now = _utc_now()
        try:
            summary = await self.get_account_summary()
            slots = await self.get_slots()
            orders = await self.get_pending_orders()
            positions = await self.get_open_positions()
            journal = await self.get_closed_journal(limit=journal_limit)
            return EnvironmentSnapshotDTO(
                environment=TradingEnvironment.PAPER,
                summary=summary,
                slots=slots,
                pending_orders=orders,
                open_positions=positions,
                closed_journal=journal,
                source_ok=summary.source_ok,
                error_message=summary.error_message,
                updated_at=now,
            )
        except Exception as exc:
            logger.error("PaperReadAdapter erreur lecture : %s", exc)
            err_sum = AccountSummaryDTO(
                environment=TradingEnvironment.PAPER,
                initial_balance=None,
                total_balance=None,
                available_balance=None,
                reserved_margin=None,
                realized_pnl=None,
                unrealized_pnl=None,
                total_fees=None,
                equity=None,
                source_ok=False,
                error_message=str(exc),
                is_incomplete=True,
                incomplete_fields=("all",),
                updated_at=now,
            )
            return EnvironmentSnapshotDTO(
                environment=TradingEnvironment.PAPER,
                summary=err_sum,
                slots=(),
                pending_orders=(),
                open_positions=(),
                closed_journal=(),
                source_ok=False,
                error_message=str(exc),
                updated_at=now,
            )


# ==============================================================================
# Adaptateurs DEMO & LIVE (lecture seule stricte, isolation gateway garantie)
# ==============================================================================


class _ExchangeReadAdapter:
    """Base commune en lecture seule pour DemoReadAdapter (OKX Demo) et LiveReadAdapter (verrouillé)."""

    def __init__(
        self,
        *,
        environment: TradingEnvironment,
        gateway: Any | None = None,
        exchange_adapter: Any | None = None,
        position_manager: Any | None = None,
        trade_repository: Any | None = None,
        price_cache: Any | None = None,
        orchestrator: Any | None = None,
    ) -> None:
        if environment not in (TradingEnvironment.DEMO, TradingEnvironment.LIVE):
            raise ValueError(f"Environnement non supporté : {environment}")

        from execution.exchange_interface import ExchangeExecutionInterface

        resolved_adapter: ExchangeExecutionInterface | None = None
        if isinstance(exchange_adapter, ExchangeExecutionInterface):
            resolved_adapter = exchange_adapter
        elif isinstance(gateway, ExchangeExecutionInterface):
            resolved_adapter = gateway

        target_check = resolved_adapter if resolved_adapter is not None else gateway
        if target_check is not None:
            is_demo_gw = bool(getattr(target_check, "is_demo", False))
            if environment == TradingEnvironment.DEMO and not is_demo_gw:
                raise RuntimeError(
                    "VIOLATION ISOLATION : DemoReadAdapter ne peut pas recevoir une passerelle LIVE."
                )
            if environment == TradingEnvironment.LIVE and is_demo_gw:
                raise RuntimeError(
                    "VIOLATION ISOLATION : LiveReadAdapter ne peut pas recevoir une passerelle DEMO."
                )

        self._env = environment
        self._adapter = resolved_adapter
        self._gateway = (
            getattr(resolved_adapter, "gateway", None)
            if (resolved_adapter is not None and gateway is None)
            else gateway
        )
        self._positions = position_manager
        self._trades_repo = trade_repository
        self._price_cache = price_cache
        self._orchestrator = orchestrator

    def _resolve_adapter(self) -> Any | None:
        if self._env != TradingEnvironment.DEMO:
            return None
        if self._adapter is not None:
            return self._adapter
        if self._orchestrator is not None:
            cand = getattr(self._orchestrator, "exchange_adapter", None)
            if cand is not None and bool(getattr(cand, "is_demo", False)):
                return cand
        return None

    async def get_account_summary(self) -> AccountSummaryDTO:
        now = _utc_now()
        errors: list[str] = []
        incomplete: list[str] = ["initial_balance", "total_fees"]

        if self._env == TradingEnvironment.LIVE:
            return AccountSummaryDTO(
                environment=self._env,
                initial_balance=None,
                total_balance=None,
                available_balance=None,
                reserved_margin=None,
                realized_pnl=None,
                unrealized_pnl=None,
                total_fees=None,
                equity=None,
                source_ok=False,
                error_message="Mode LIVE désactivé (ENABLE_LIVE_TRADING=False).",
                is_incomplete=True,
                incomplete_fields=("all",),
                updated_at=now,
            )

        total_balance: Decimal | None = None
        available_balance: Decimal | None = None
        unrealized_pnl: Decimal | None = None
        exchange_equity: Decimal | None = None
        frozen_margin: Decimal | None = None

        adapter = self._resolve_adapter()
        gw = self._gateway or getattr(adapter, "gateway", None)

        if adapter is None and gw is None:
            errors.append("Adaptateur OKX Demo non configuré.")
            incomplete.extend(["total_balance", "available_balance", "unrealized_pnl"])
        else:
            try:
                if adapter is not None and hasattr(adapter, "get_account_snapshot"):
                    snap = await adapter.get_account_snapshot(currency="USDT")
                    total_balance = (
                        snap.cash_balance
                        if snap.cash_balance is not None
                        else snap.currency_equity
                    )
                    available_balance = snap.available_balance
                    unrealized_pnl = snap.unrealized_pnl
                    exchange_equity = (
                        snap.currency_equity
                        if snap.currency_equity is not None
                        else snap.total_equity
                    )
                    frozen_margin = snap.frozen_margin
                elif gw is not None and hasattr(gw, "get_account_balance"):
                    bal = await gw.get_account_balance(asset="USDT")
                    if isinstance(bal, dict):
                        total_balance = _to_decimal(
                            bal.get("cash_balance")
                            if bal.get("cash_balance") is not None
                            else bal.get("currency_equity")
                        )
                        available_balance = _to_decimal(bal.get("available_balance"))
                        unrealized_pnl = _to_decimal(bal.get("unrealized_pnl"))
                        exchange_equity = _to_decimal(
                            bal.get("currency_equity")
                            if bal.get("currency_equity") is not None
                            else bal.get("total_equity")
                        )
                        frozen_margin = _to_decimal(bal.get("frozen_margin"))
                    else:
                        total_balance = _to_decimal(bal)
                        available_balance = _to_decimal(bal)
                        unrealized_pnl = Decimal("0")
            except Exception as exc:
                errors.append(f"OKX Demo inaccessible ({exc.__class__.__name__})")
                incomplete.extend(["total_balance", "available_balance", "unrealized_pnl"])

        # Marge réservée : priorité à la marge gelée/occupée OKX ou aux positions ouvertes suivies
        reserved_margin: Decimal | None = None
        if self._positions is not None:
            margin_acc = Decimal("0")
            for t in self._positions.all():
                if t.slot.trading_mode == self._env and t.status == TradeStatus.OPEN:
                    lev = (
                        int(t.leverage_profile.value)
                        if (t.leverage_profile and t.leverage_profile.value > 0)
                        else 1
                    )
                    margin_acc += (t.quantity * t.entry_price) / Decimal(lev)
            if frozen_margin is not None and frozen_margin > margin_acc:
                reserved_margin = frozen_margin
            else:
                reserved_margin = margin_acc
        elif frozen_margin is not None:
            reserved_margin = frozen_margin
        else:
            incomplete.append("reserved_margin")

        realized_pnl: Decimal | None = None
        if self._trades_repo is not None:
            try:
                raw_rpnl = await self._trades_repo.get_realized_pnl(trading_mode=self._env)
                realized_pnl = _to_decimal(raw_rpnl)
            except Exception as exc:
                errors.append(f"TradeRepository SQLite indisponible ({exc.__class__.__name__})")
                incomplete.append("realized_pnl")
        else:
            incomplete.append("realized_pnl")

        equity: Decimal | None = exchange_equity
        if equity is None:
            if total_balance is not None and unrealized_pnl is not None:
                equity = total_balance + unrealized_pnl
            elif total_balance is not None:
                equity = total_balance
            else:
                incomplete.append("equity")

        return AccountSummaryDTO(
            environment=self._env,
            initial_balance=None,
            total_balance=total_balance,
            available_balance=available_balance,
            reserved_margin=reserved_margin,
            realized_pnl=realized_pnl,
            unrealized_pnl=unrealized_pnl,
            total_fees=None,
            equity=equity,
            source_ok=(len(errors) == 0),
            error_message=" ; ".join(errors) if errors else None,
            is_incomplete=bool(incomplete),
            incomplete_fields=tuple(sorted(set(incomplete))),
            updated_at=now,
        )

    async def get_slots(self) -> tuple[SlotOverviewDTO, ...]:
        open_trades = (
            [
                t
                for t in self._positions.all()
                if t.slot.trading_mode == self._env and t.status == TradeStatus.OPEN
            ]
            if self._positions is not None
            else []
        )
        pending_orders = await self.get_pending_orders()
        out: list[SlotOverviewDTO] = []
        for slot in get_slots(self._env):
            ctx = (
                self._orchestrator.get_slot_context(slot.slot_id)
                if self._orchestrator is not None
                else None
            )
            state = getattr(ctx.state, "value", str(ctx.state)) if ctx is not None else "UNCONFIGURED"
            cfg = ctx.config if ctx is not None else None
            out.append(
                SlotOverviewDTO(
                    slot_id=slot.slot_id,
                    environment=self._env,
                    state=state,
                    symbol=cfg.asset_symbol if cfg is not None else None,
                    strategy=(
                        cfg.strategy.name
                        if (cfg is not None and hasattr(cfg.strategy, "name"))
                        else None
                    ),
                    execution_mode=(
                        cfg.execution_mode.value
                        if (cfg is not None and hasattr(cfg.execution_mode, "value"))
                        else None
                    ),
                    capital_max=_to_decimal(cfg.capital_max) if cfg is not None else None,
                    open_positions_count=sum(
                        1 for t in open_trades if t.slot.slot_id == slot.slot_id
                    ),
                    pending_orders_count=sum(
                        1 for o in pending_orders if o.slot_id == slot.slot_id
                    ),
                )
            )
        return tuple(out)

    async def get_pending_orders(self) -> tuple[OrderDTO, ...]:
        if self._env != TradingEnvironment.DEMO:
            return ()

        adapter = self._resolve_adapter()
        if adapter is None:
            return ()

        out: list[OrderDTO] = []
        seen_ids: set[str] = set()

        ckpt_by_cl: dict[str, dict[str, Any]] = {}
        lifecycle = getattr(adapter, "lifecycle", None)
        if lifecycle is not None and hasattr(lifecycle.repository, "get_all_active_order_checkpoints"):
            try:
                ckpts = await lifecycle.repository.get_all_active_order_checkpoints(
                    trading_mode="demo",
                    exchange="OKX",
                )
                for ck in ckpts:
                    ident = ck.get("identity") if isinstance(ck.get("identity"), dict) else {}
                    cl = str(ident.get("cl_ord_id", "")).strip()
                    if cl:
                        ckpt_by_cl[cl] = ck
            except Exception:
                pass

        gw = getattr(adapter, "gateway", None) or self._gateway
        if gw is not None and hasattr(gw, "get_pending_orders"):
            try:
                raw_orders = await gw.get_pending_orders(inst_type="SWAP")
                for o in raw_orders:
                    oid = o.ord_id or o.cl_ord_id
                    if not oid or oid in seen_ids:
                        continue
                    seen_ids.add(oid)
                    ck = ckpt_by_cl.get(o.cl_ord_id, {})
                    ident = ck.get("identity") if isinstance(ck.get("identity"), dict) else {}
                    slot_id = str(ident.get("slot_id") or "DEMO-UNASSIGNED")

                    qty_dec = o.sz
                    sym = o.inst_id
                    try:
                        inst = await gw.get_swap_instrument(o.inst_id)
                        sym = inst.canonical_stark_symbol or o.inst_id
                        if inst.is_base_valued_contract:
                            from market.okx_instruments import contracts_to_base_quantity

                            qty_dec = contracts_to_base_quantity(inst, o.sz)
                    except Exception:
                        pass

                    lev_int = int(o.lever) if o.lever is not None and o.lever >= Decimal("1") else 1
                    created_dt = o.created_at_utc or _utc_now()
                    out.append(
                        OrderDTO(
                            order_id=oid,
                            slot_id=slot_id,
                            environment=self._env,
                            symbol=sym,
                            side=o.side.upper(),
                            status=o.state.upper(),
                            requested_price=o.px,
                            filled_price=o.avg_px,
                            quantity=qty_dec,
                            leverage=lev_int,
                            stop_loss=o.sl_trigger_px,
                            take_profit=o.tp_trigger_px,
                            created_at=_ensure_utc(created_dt) or _utc_now(),
                        )
                    )
            except Exception as exc:
                logger.debug("[DemoReadAdapter] Lecture ordres ouverts OKX ignorée : %s", exc)

        for cl_id, ck in ckpt_by_cl.items():
            ident = ck.get("identity") if isinstance(ck.get("identity"), dict) else {}
            oid = str(ident.get("ord_id") or cl_id)
            if oid in seen_ids or cl_id in seen_ids:
                continue
            state_str = str(ck.get("state", "UNKNOWN")).upper()
            if state_str not in ("CREATED", "UNKNOWN", "PENDING", "PARTIALLY_FILLED"):
                continue
            seen_ids.add(oid)
            req_base = (
                _to_decimal(ck.get("requested_base_quantity"))
                or _to_decimal(ck.get("requested_contracts"))
                or Decimal("0")
            )
            req_px = _to_decimal(ck.get("requested_price"))
            c_ms = ck.get("created_at_ms")
            c_dt = (
                datetime.fromtimestamp(int(c_ms) / 1000.0, tz=timezone.utc)
                if isinstance(c_ms, int)
                else _utc_now()
            )
            out.append(
                OrderDTO(
                    order_id=oid,
                    slot_id=str(ident.get("slot_id") or "DEMO-UNASSIGNED"),
                    environment=self._env,
                    symbol=str(ident.get("inst_id") or ""),
                    side=str(ck.get("side") or "").upper(),
                    status=state_str,
                    requested_price=req_px,
                    filled_price=None,
                    quantity=req_base,
                    leverage=1,
                    stop_loss=None,
                    take_profit=None,
                    created_at=c_dt,
                )
            )

        return tuple(out)

    async def get_open_positions(self) -> tuple[PositionDTO, ...]:
        if self._env == TradingEnvironment.LIVE:
            return ()

        adapter = self._resolve_adapter()
        okx_by_sym_side: dict[tuple[str, str], Any] = {}
        if adapter is not None and hasattr(adapter, "get_open_positions"):
            try:
                ex_positions = await adapter.get_open_positions()
                for ep in ex_positions:
                    okx_by_sym_side[(ep.symbol.upper(), ep.net_side.upper())] = ep
                    okx_by_sym_side[(ep.inst_id.upper(), ep.net_side.upper())] = ep
            except Exception as exc:
                logger.debug("[DemoReadAdapter] Lecture positions OKX Demo ignorée : %s", exc)

        out: list[PositionDTO] = []
        matched_keys: set[tuple[str, str]] = set()

        if self._positions is not None:
            for t in self._positions.all():
                if t.slot.trading_mode != self._env or t.status != TradeStatus.OPEN:
                    continue
                side_up = t.side.value.upper()
                ex_match = okx_by_sym_side.get((t.symbol.upper(), side_up))
                if ex_match is not None:
                    matched_keys.add((ex_match.inst_id.upper(), ex_match.net_side.upper()))

                lev = (
                    int(ex_match.leverage)
                    if (
                        ex_match is not None
                        and ex_match.leverage is not None
                        and ex_match.leverage >= Decimal("1")
                    )
                    else (
                        int(t.leverage_profile.value)
                        if (t.leverage_profile and t.leverage_profile.value > 0)
                        else 1
                    )
                )
                margin = (
                    ex_match.margin
                    if (ex_match is not None and ex_match.margin is not None)
                    else (t.quantity * t.entry_price) / Decimal(lev)
                )

                mark_px: Decimal | None = ex_match.mark_price if ex_match is not None else None
                is_stale = mark_px is None
                if self._price_cache is not None:
                    entry = self._price_cache.get_price(
                        t.symbol, market_type="FUTURES", max_age_ms=15_000
                    )
                    if entry is not None:
                        mark_px = _to_decimal(entry.last)
                        is_stale = False

                upl_val: Decimal | None = ex_match.unrealized_pnl if ex_match is not None else None
                fees_val = (
                    t.fees if (t.fees is not None and t.fees > Decimal("0")) else t.entry_fee
                )

                inc: list[str] = []
                if upl_val is None:
                    inc.append("unrealized_pnl")
                if mark_px is None:
                    inc.append("mark_price")
                if fees_val is None:
                    inc.append("fees")

                out.append(
                    PositionDTO(
                        position_id=t.id or f"{t.slot.slot_id}:{t.symbol}",
                        trade_id=t.id or f"{t.slot.slot_id}:{t.symbol}",
                        slot_id=t.slot.slot_id,
                        environment=self._env,
                        exchange="OKX",
                        symbol=t.symbol,
                        side=t.side.value,
                        entry_price=t.entry_price,
                        mark_price=mark_px,
                        quantity=t.quantity,
                        leverage=lev,
                        margin=margin,
                        stop_loss=t.stop_loss,
                        take_profit=t.take_profit,
                        unrealized_pnl=upl_val,
                        fees=fees_val,
                        opened_at=_ensure_utc(t.created_at),
                        is_price_stale=is_stale,
                        incomplete_fields=tuple(inc),
                    )
                )

        seen_untracked: set[tuple[str, str]] = set()
        for ep in okx_by_sym_side.values():
            ukey = (ep.inst_id.upper(), ep.net_side.upper())
            if ukey in matched_keys or ukey in seen_untracked:
                continue
            seen_untracked.add(ukey)
            lev_ep = (
                int(ep.leverage)
                if (ep.leverage is not None and ep.leverage >= Decimal("1"))
                else 1
            )
            entry_ep = ep.entry_price or Decimal("0")
            opened_dt = (
                datetime.fromtimestamp(ep.updated_at_ms / 1000.0, tz=timezone.utc)
                if ep.updated_at_ms is not None
                else None
            )
            out.append(
                PositionDTO(
                    position_id=f"okx:{ep.inst_id}:{ep.pos_side}",
                    trade_id=f"okx:{ep.inst_id}:{ep.pos_side}",
                    slot_id="OKX-DEMO",
                    environment=self._env,
                    exchange="OKX",
                    symbol=ep.symbol,
                    side=ep.net_side,
                    entry_price=entry_ep,
                    mark_price=ep.mark_price,
                    quantity=ep.base_quantity,
                    leverage=lev_ep,
                    margin=ep.margin,
                    stop_loss=Decimal("0"),
                    take_profit=Decimal("0"),
                    unrealized_pnl=ep.unrealized_pnl,
                    fees=None,
                    opened_at=opened_dt,
                    is_price_stale=(ep.mark_price is None),
                    incomplete_fields=("fees", "stop_loss", "take_profit"),
                )
            )

        return tuple(out)

    async def get_closed_journal(self, *, limit: int = 100) -> tuple[TradeJournalEntryDTO, ...]:
        if self._trades_repo is None:
            return ()
        trades = await self._trades_repo.get_closed_trades(trading_mode=self._env)
        trades_sorted = sorted(
            trades,
            key=lambda t: t.closed_at or t.created_at or datetime.min.replace(tzinfo=timezone.utc),
            reverse=True,
        )[:limit]
        out: list[TradeJournalEntryDTO] = []
        for t in trades_sorted:
            inc: list[str] = []
            fees_val = t.fees if t.fees is not None else None
            if fees_val is None:
                inc.append("fees")
            if t.exit_price is None:
                inc.append("exit_price")

            gross_val = getattr(t, "gross_pnl", None)
            if gross_val is None:
                inc.append("gross_pnl")

            net_val = getattr(t, "net_pnl", None)
            if net_val is None and getattr(t, "pnl_source", None) == "EXCHANGE_CONFIRMED":
                net_val = t.pnl
            if net_val is None:
                inc.append("net_pnl")

            ref_pnl = net_val if net_val is not None else (t.pnl if t.pnl is not None else gross_val)
            if ref_pnl is None:
                res = None
            else:
                res = "WIN" if ref_pnl > Decimal("0") else ("LOSS" if ref_pnl < Decimal("0") else "BREAKEVEN")

            exit_reason_val = getattr(t, "exit_reason", None)
            if exit_reason_val is None:
                inc.append("exit_reason")

            dur = (
                (t.closed_at - t.created_at).total_seconds()
                if (t.closed_at is not None and t.created_at is not None)
                else None
            )
            if dur is None:
                inc.append("trade_duration_sec")

            strat_name = getattr(getattr(t, "strategy", None), "name", None)
            lev_val = getattr(getattr(t, "leverage_profile", None), "max_leverage", None)
            if lev_val is None:
                lev_val = getattr(getattr(t, "leverage_profile", None), "value", None)

            out.append(
                TradeJournalEntryDTO(
                    trade_id=t.id or f"{t.slot.slot_id}:{t.symbol}",
                    slot_id=t.slot.slot_id,
                    environment=self._env,
                    exchange="OKX",
                    symbol=t.symbol,
                    side=t.side.value,
                    entry_price=t.entry_price,
                    exit_price=t.exit_price,
                    quantity=t.quantity,
                    fees=fees_val,
                    gross_pnl=gross_val,
                    net_pnl=net_val,
                    opened_at=_ensure_utc(t.created_at),
                    closed_at=_ensure_utc(t.closed_at),
                    trade_duration_sec=dur,
                    exit_reason=exit_reason_val,
                    result=res,
                    strategy=strat_name,
                    leverage=int(lev_val) if lev_val is not None else None,
                    incomplete_fields=tuple(inc),
                )
            )
        return tuple(out)

    async def get_snapshot(self, *, journal_limit: int = 100) -> EnvironmentSnapshotDTO:
        now = _utc_now()
        errors: list[str] = []
        summary = await self.get_account_summary()
        if not summary.source_ok and summary.error_message:
            errors.append(summary.error_message)
        slots = await self.get_slots()
        pending_orders = await self.get_pending_orders()
        positions = await self.get_open_positions()
        try:
            journal = await self.get_closed_journal(limit=journal_limit)
        except Exception as exc:
            journal = ()
            errors.append(f"Historique indisponible ({exc.__class__.__name__})")

        return EnvironmentSnapshotDTO(
            environment=self._env,
            summary=summary,
            slots=slots,
            pending_orders=pending_orders,
            open_positions=positions,
            closed_journal=journal,
            source_ok=(len(errors) == 0),
            error_message=" ; ".join(errors) if errors else None,
            updated_at=now,
        )


class DemoReadAdapter(_ExchangeReadAdapter):
    """Adaptateur en lecture seule exclusivement pour l'environnement OKX DEMO."""

    def __init__(
        self,
        *,
        demo_gateway: Any | None = None,
        exchange_adapter: Any | None = None,
        position_manager: Any | None = None,
        trade_repository: Any | None = None,
        price_cache: Any | None = None,
        orchestrator: Any | None = None,
    ) -> None:
        super().__init__(
            environment=TradingEnvironment.DEMO,
            gateway=demo_gateway,
            exchange_adapter=exchange_adapter,
            position_manager=position_manager,
            trade_repository=trade_repository,
            price_cache=price_cache,
            orchestrator=orchestrator,
        )


class LiveReadAdapter(_ExchangeReadAdapter):
    """Adaptateur en lecture seule exclusivement pour l'environnement LIVE."""

    def __init__(
        self,
        *,
        live_gateway: Any | None,
        position_manager: Any | None,
        trade_repository: Any | None,
        price_cache: Any | None = None,
        orchestrator: Any | None = None,
    ) -> None:
        super().__init__(
            environment=TradingEnvironment.LIVE,
            gateway=live_gateway,
            position_manager=position_manager,
            trade_repository=trade_repository,
            price_cache=price_cache,
            orchestrator=orchestrator,
        )


# ==============================================================================
# Façade Commune : TradingReadService
# ==============================================================================


class TradingReadService:
    """
    Façade unique en lecture seule sur PAPER, DEMO et LIVE.
    Une panne sur un environnement n'affecte jamais la consultation des deux autres.
    """

    def __init__(
        self,
        *,
        paper_adapter: PaperReadAdapter | None = None,
        demo_adapter: DemoReadAdapter | None = None,
        live_adapter: LiveReadAdapter | None = None,
    ) -> None:
        self._adapters: dict[TradingEnvironment, PaperReadAdapter | DemoReadAdapter | LiveReadAdapter] = {}
        if paper_adapter is not None:
            self._adapters[TradingEnvironment.PAPER] = paper_adapter
        if demo_adapter is not None:
            self._adapters[TradingEnvironment.DEMO] = demo_adapter
        if live_adapter is not None:
            self._adapters[TradingEnvironment.LIVE] = live_adapter

    def _get_adapter(
        self,
        environment: TradingEnvironment,
    ) -> PaperReadAdapter | DemoReadAdapter | LiveReadAdapter | None:
        return self._adapters.get(environment)

    async def get_environment_snapshot(
        self,
        environment: TradingEnvironment,
        *,
        journal_limit: int = 100,
    ) -> EnvironmentSnapshotDTO:
        adapter = self._get_adapter(environment)
        now = _utc_now()
        if adapter is None:
            err = f"Adaptateur {environment.value.upper()} non configuré."
            return EnvironmentSnapshotDTO(
                environment=environment,
                summary=AccountSummaryDTO(
                    environment=environment,
                    initial_balance=None,
                    total_balance=None,
                    available_balance=None,
                    reserved_margin=None,
                    realized_pnl=None,
                    unrealized_pnl=None,
                    total_fees=None,
                    equity=None,
                    source_ok=False,
                    error_message=err,
                    is_incomplete=True,
                    incomplete_fields=("all",),
                    updated_at=now,
                ),
                slots=(),
                pending_orders=(),
                open_positions=(),
                closed_journal=(),
                source_ok=False,
                error_message=err,
                updated_at=now,
            )
        return await adapter.get_snapshot(journal_limit=journal_limit)

    async def get_global_snapshot(
        self,
        *,
        journal_limit: int = 100,
    ) -> dict[TradingEnvironment, EnvironmentSnapshotDTO]:
        envs = (TradingEnvironment.PAPER, TradingEnvironment.DEMO, TradingEnvironment.LIVE)
        results = await asyncio.gather(
            *(self.get_environment_snapshot(env, journal_limit=journal_limit) for env in envs),
            return_exceptions=False,
        )
        return dict(zip(envs, results))

    async def get_global_journal(self, *, limit: int = 100) -> tuple[TradeJournalEntryDTO, ...]:
        snapshots = await self.get_global_snapshot(journal_limit=limit)
        combined: list[TradeJournalEntryDTO] = []
        for snap in snapshots.values():
            combined.extend(snap.closed_journal)
        combined.sort(
            key=lambda e: e.closed_at or e.opened_at or datetime.min.replace(tzinfo=timezone.utc),
            reverse=True,
        )
        return tuple(combined[:limit])
