"""
market/okx_execution_lifecycle_service.py

Service d'intégration contrôlée coordonnant hors ligne :
- B2.2.2 (`market/okx_reconciliation.py`) : normalisation `Decimal` et réconciliation des exécutions.
- B2.2.3 (`market/okx_order_lifecycle.py`) : machine à états et registre de cycle de vie des ordres.
- B2.2.4 (`market/okx_lifecycle_repository.py`) : persistance atomique SQLite WAL et restauration.

Principes stricts :
1. Zéro duplication métier : le service orchestre exclusivement les briques existantes.
2. SQLite comme source de vérité : le registre en mémoire (`OkxOrderLifecycleRegistry`) n'est
   mis à jour qu'APRÈS la réussite du `COMMIT` SQLite (en cas d'erreur avant `COMMIT` ou
   d'interruption simulée après `COMMIT`, la mémoire ne précède jamais la base et la reprise
   depuis SQLite reconstruit fidèlement l'état validé).
3. Zéro appel réseau, zéro soumission/annulation/fermeture d'ordre réelle ou Demo,
   aucun couplage à `OrderManager`, `ExecutionEngine`, `SlotOrchestrator` ni `PAPER`,
   et interdiction stricte du mode `LIVE`.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from decimal import Decimal
import sqlite3
from typing import Callable, Iterable, Mapping

from config.trading_mode import TradingEnvironment
from market.okx_instruments import (
    OkxInstrumentNotFoundError,
    OkxInvalidInstrumentError,
    OkxSwapInstrument,
)
from market.okx_lifecycle_repository import (
    LifecycleRecoveryReport,
    OkxLifecycleRepository,
    PersistedFillRow,
    PersistedTransitionRow,
)
from market.okx_models import OkxFillData, OkxOrderData
from market.okx_order_lifecycle import (
    LifecycleUpdateResult,
    OkxOrderLifecycleRegistry,
    OkxOrderStateMachine,
    OrderIdentity,
    OrderLifecycleSnapshot,
    OrderLifecycleState,
)
from market.okx_reconciliation import (
    NormalizedFillEvent,
    OrderReconciliationResult,
    ReconciliationStatus,
    normalize_okx_fill,
)
from storage.exchange_outbox import DEFAULT_EXCHANGE_OUTBOX_DB_PATH


# ==============================================================================
# Résultat explicite d'intégration B2.2.5
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OrderExecutionIntegrationResult:
    """Résultat complet, immuable et vérifiable d'une opération du service d'intégration B2.2.5."""

    internal_uid: str
    inst_id: str
    ord_id: str
    cl_ord_id: str
    previous_state: OrderLifecycleState | None
    current_state: OrderLifecycleState
    state_changed: bool
    is_duplicate_event: bool
    is_stale_event: bool
    ignored_on_terminal: bool
    normalized_fills: tuple[NormalizedFillEvent, ...]
    reconciliation_result: OrderReconciliationResult | None
    snapshot: OrderLifecycleSnapshot
    persisted_reconciliation_version: int
    accounting_invariant_satisfied: bool


# ==============================================================================
# Service d'intégration contrôlée (B2.2.2 + B2.2.3 + B2.2.4)
# ==============================================================================


class OkxExecutionLifecycleService:
    """
    Coordonne la normalisation des fills (B2.2.2), la machine à états (B2.2.3)
    et la persistance atomique SQLite WAL / restauration après redémarrage (B2.2.4).
    """

    def __init__(
        self,
        *,
        sqlite_path: str = DEFAULT_EXCHANGE_OUTBOX_DB_PATH,
        repository: OkxLifecycleRepository | None = None,
        instruments: Iterable[OkxSwapInstrument] = (),
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        busy_timeout_ms: int = 5000,
    ) -> None:
        # Valider immédiatement l'identité de périmètre (bloque notamment `trading_mode='live'`)
        scope_check = OrderIdentity(
            exchange=exchange,
            trading_mode=trading_mode.value if isinstance(trading_mode, TradingEnvironment) else trading_mode,
            inst_id="BTC-USDT-SWAP",
            cl_ord_id="_service_scope_check_",
        )
        self._exchange: str = scope_check.exchange
        self._trading_mode: str = scope_check.trading_mode

        self._owns_repository: bool = repository is None
        self._repository: OkxLifecycleRepository = (
            repository
            if repository is not None
            else OkxLifecycleRepository(
                sqlite_path=sqlite_path,
                busy_timeout_ms=busy_timeout_ms,
            )
        )
        self._instruments: dict[str, OkxSwapInstrument] = {}
        for inst in instruments:
            self.register_instrument(inst)

        self._registry: OkxOrderLifecycleRegistry = OkxOrderLifecycleRegistry()
        self._last_recovery_report: LifecycleRecoveryReport | None = None
        self._service_lock = asyncio.Lock()

    @property
    def exchange(self) -> str:
        return self._exchange

    @property
    def trading_mode(self) -> str:
        return self._trading_mode

    @property
    def repository(self) -> OkxLifecycleRepository:
        return self._repository

    @property
    def registry(self) -> OkxOrderLifecycleRegistry:
        return self._registry

    @property
    def last_recovery_report(self) -> LifecycleRecoveryReport | None:
        return self._last_recovery_report

    def register_instrument(self, instrument: OkxSwapInstrument) -> None:
        """Enregistre ou rafraîchit les métadonnées `OkxSwapInstrument` utilisables par le service."""
        if not isinstance(instrument, OkxSwapInstrument):
            raise OkxInvalidInstrumentError(
                f"OkxSwapInstrument requis (reçu : {type(instrument).__name__})."
            )
        self._instruments[instrument.inst_id] = instrument

    def get_instrument(self, inst_id: str) -> OkxSwapInstrument:
        key = inst_id.strip().upper()
        inst = self._instruments.get(key)
        if inst is None:
            raise OkxInstrumentNotFoundError(
                f"Instrument '{key}' non enregistré dans OkxExecutionLifecycleService."
            )
        return inst

    async def initialize_and_restore(
        self,
        *,
        include_terminal: bool = False,
        mark_anomalies_in_db: bool = True,
    ) -> LifecycleRecoveryReport:
        """
        Initialise le repository SQLite WAL et restaure de façon déterministe le registre mémoire,
        l'agrégateur de fills partagé et les index `ord_id` / `cl_ord_id`.
        """
        async with self._service_lock:
            await self._repository.initialize()
            report = await self._repository.restore_state(
                instruments_by_id=dict(self._instruments),
                include_terminal=include_terminal,
                trading_mode=self._trading_mode,
                exchange=self._exchange,
                mark_anomalies_in_db=mark_anomalies_in_db,
            )
            self._registry = report.registry
            self._last_recovery_report = report
            return report

    async def close(self) -> None:
        """Ferme proprement le repository SQLite sous-jacent s'il est détenu par le service."""
        async with self._service_lock:
            if self._owns_repository:
                await self._repository.close()

    async def _sync_committed_order_to_memory(
        self,
        *,
        internal_uid: str,
        instrument: OkxSwapInstrument,
        keep_terminal_in_memory: bool = True,
    ) -> None:
        """
        Synchronise `self._registry` en mémoire EXCLUSIVEMENT depuis le checkpoint déjà validé (`COMMIT`)
        dans SQLite. Garantit que la mémoire reflète fidèlement la vérité SQLite.
        """
        ckpt = await self._repository.get_order_checkpoint(
            internal_uid,
            trading_mode=self._trading_mode,
            exchange=self._exchange,
        )
        if ckpt is None:
            return
        machine = OkxOrderStateMachine.from_checkpoint(
            ckpt,
            instrument=instrument,
            shared_aggregator=self._registry._aggregator,
        )
        snap = machine.snapshot()
        needs_tracking = (
            keep_terminal_in_memory
            or not machine.is_terminal
            or snap.last_reconciliation_status == ReconciliationStatus.PENDING_DATA
        )
        if needs_tracking:
            self._registry._machines_by_uid[internal_uid] = machine
            self._registry._sync_identity_indexes(machine)
        else:
            self._registry._machines_by_uid.pop(internal_uid, None)

    @staticmethod
    def _build_result_from_update(
        update: LifecycleUpdateResult,
        normalized_fills: tuple[NormalizedFillEvent, ...] = (),
    ) -> OrderExecutionIntegrationResult:
        snap = update.snapshot
        return OrderExecutionIntegrationResult(
            internal_uid=snap.identity.internal_uid,
            inst_id=snap.identity.inst_id,
            ord_id=snap.identity.ord_id,
            cl_ord_id=snap.identity.cl_ord_id,
            previous_state=update.previous_state,
            current_state=update.current_state,
            state_changed=update.state_changed,
            is_duplicate_event=update.is_duplicate_event,
            is_stale_event=update.is_stale_event,
            ignored_on_terminal=update.ignored_on_terminal,
            normalized_fills=normalized_fills,
            reconciliation_result=update.reconciliation_result,
            snapshot=snap,
            persisted_reconciliation_version=snap.reconciliation_version,
            accounting_invariant_satisfied=snap.accounting_invariant_satisfied,
        )

    # --------------------------------------------------------------------------
    # Opérations coordonnées (Validation B2.2.2 -> Machine B2.2.3 -> SQLite B2.2.4 -> Sync RAM)
    # --------------------------------------------------------------------------

    async def create_local_order(
        self,
        *,
        inst_id: str,
        side: str,
        requested_contracts: Decimal | str | int,
        cl_ord_id: str = "",
        ord_id: str = "",
        ord_type: str = "limit",
        td_mode: str = "isolated",
        pos_side: str = "",
        requested_price: Decimal | str | int | None = None,
        internal_uid: str = "",
        slot_id: str = "",
        client_trade_uid: str = "",
        algo_id: str = "",
        attach_algo_cl_ord_id: str = "",
        order_role: str = "",
        initial_state: OrderLifecycleState = OrderLifecycleState.CREATED,
        created_at_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> OrderExecutionIntegrationResult:
        """Crée localement un ordre, le persiste atomiquement en SQLite, puis synchronise le registre mémoire."""
        inst = self.get_instrument(inst_id)
        async with self._service_lock:
            snap = await self._repository.create_order(
                instrument=inst,
                side=side,
                requested_contracts=requested_contracts,
                cl_ord_id=cl_ord_id,
                ord_id=ord_id,
                trading_mode=self._trading_mode,
                exchange=self._exchange,
                ord_type=ord_type,
                td_mode=td_mode,
                pos_side=pos_side,
                requested_price=requested_price,
                internal_uid=internal_uid,
                slot_id=slot_id,
                client_trade_uid=client_trade_uid,
                algo_id=algo_id,
                attach_algo_cl_ord_id=attach_algo_cl_ord_id,
                order_role=order_role,
                initial_state=initial_state,
                created_at_ms=created_at_ms,
                _before_commit_hook=_before_commit_hook,
                _after_commit_hook=_after_commit_hook,
            )
            await self._sync_committed_order_to_memory(
                internal_uid=snap.identity.internal_uid,
                instrument=inst,
            )
            return OrderExecutionIntegrationResult(
                internal_uid=snap.identity.internal_uid,
                inst_id=snap.identity.inst_id,
                ord_id=snap.identity.ord_id,
                cl_ord_id=snap.identity.cl_ord_id,
                previous_state=None,
                current_state=snap.state,
                state_changed=True,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                normalized_fills=(),
                reconciliation_result=None,
                snapshot=snap,
                persisted_reconciliation_version=snap.reconciliation_version,
                accounting_invariant_satisfied=snap.accounting_invariant_satisfied,
            )

    async def mark_order_accepted(
        self,
        *,
        inst_id: str,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        event_ts_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> OrderExecutionIntegrationResult:
        """Passe un ordre à `PENDING` (et lie éventuellement `ord_id`), persiste en SQLite puis met à jour la RAM."""
        inst = self.get_instrument(inst_id)
        async with self._service_lock:
            upd = await self._repository.mark_accepted(
                instrument=inst,
                internal_uid=internal_uid,
                ord_id=ord_id,
                cl_ord_id=cl_ord_id,
                event_ts_ms=event_ts_ms,
                trading_mode=self._trading_mode,
                exchange=self._exchange,
                _before_commit_hook=_before_commit_hook,
                _after_commit_hook=_after_commit_hook,
            )
            await self._sync_committed_order_to_memory(
                internal_uid=upd.snapshot.identity.internal_uid,
                instrument=inst,
            )
            return self._build_result_from_update(upd)

    async def mark_order_unknown(
        self,
        *,
        inst_id: str,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        reason: str = "Résultat de soumission inconnu; réconciliation requise",
        event_ts_ms: int | None = None,
    ) -> OrderExecutionIntegrationResult:
        """Persiste l'ambiguïté réseau comme UNKNOWN; aucun POST n'est relancé."""
        inst = self.get_instrument(inst_id)
        async with self._service_lock:
            upd = await self._repository.mark_unknown(
                instrument=inst,
                internal_uid=internal_uid,
                ord_id=ord_id,
                cl_ord_id=cl_ord_id,
                reason=reason,
                event_ts_ms=event_ts_ms,
                trading_mode=self._trading_mode,
                exchange=self._exchange,
            )
            await self._sync_committed_order_to_memory(internal_uid=upd.snapshot.identity.internal_uid, instrument=inst)
            return self._build_result_from_update(upd)

    async def request_order_cancel(
        self,
        *,
        inst_id: str,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        reason: str = "Demande d'annulation initiée",
        event_ts_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> OrderExecutionIntegrationResult:
        """Passe un ordre actif à `CANCEL_PENDING` de façon durable puis synchronise la RAM."""
        inst = self.get_instrument(inst_id)
        async with self._service_lock:
            upd = await self._repository.request_cancel(
                instrument=inst,
                internal_uid=internal_uid,
                ord_id=ord_id,
                cl_ord_id=cl_ord_id,
                reason=reason,
                event_ts_ms=event_ts_ms,
                trading_mode=self._trading_mode,
                exchange=self._exchange,
                _before_commit_hook=_before_commit_hook,
                _after_commit_hook=_after_commit_hook,
            )
            await self._sync_committed_order_to_memory(
                internal_uid=upd.snapshot.identity.internal_uid,
                instrument=inst,
            )
            return self._build_result_from_update(upd)

    async def mark_order_rejected(
        self,
        *,
        inst_id: str,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        reason: str = "Ordre rejeté par OKX",
        event_ts_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> OrderExecutionIntegrationResult:
        inst = self.get_instrument(inst_id)
        async with self._service_lock:
            upd = await self._repository.mark_rejected(
                instrument=inst,
                internal_uid=internal_uid,
                ord_id=ord_id,
                cl_ord_id=cl_ord_id,
                reason=reason,
                event_ts_ms=event_ts_ms,
                trading_mode=self._trading_mode,
                exchange=self._exchange,
                _before_commit_hook=_before_commit_hook,
                _after_commit_hook=_after_commit_hook,
            )
            await self._sync_committed_order_to_memory(
                internal_uid=upd.snapshot.identity.internal_uid,
                instrument=inst,
            )
            return self._build_result_from_update(upd)

    async def mark_order_expired(
        self,
        *,
        inst_id: str,
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        reason: str = "Ordre expiré",
        event_ts_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> OrderExecutionIntegrationResult:
        inst = self.get_instrument(inst_id)
        async with self._service_lock:
            upd = await self._repository.mark_expired(
                instrument=inst,
                internal_uid=internal_uid,
                ord_id=ord_id,
                cl_ord_id=cl_ord_id,
                reason=reason,
                event_ts_ms=event_ts_ms,
                trading_mode=self._trading_mode,
                exchange=self._exchange,
                _before_commit_hook=_before_commit_hook,
                _after_commit_hook=_after_commit_hook,
            )
            await self._sync_committed_order_to_memory(
                internal_uid=upd.snapshot.identity.internal_uid,
                instrument=inst,
            )
            return self._build_result_from_update(upd)

    async def ingest_fills(
        self,
        fills: Iterable[OkxFillData],
        *,
        inst_id: str = "",
        internal_uid: str = "",
        ord_id: str = "",
        cl_ord_id: str = "",
        expect_complete_fills: bool = False,
        processed_at_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> OrderExecutionIntegrationResult:
        """
        Normalise un ou plusieurs fills simulés via B2.2.2, met à jour la machine à états B2.2.3
        et persiste atomiquement dans SQLite via B2.2.4 avant de synchroniser la mémoire.
        """
        fill_list = list(fills)
        resolved_inst_id = inst_id.strip().upper() or (fill_list[0].inst_id if fill_list else "")
        inst = self.get_instrument(resolved_inst_id)

        # Étape B2.2.2 : normalisation explicite en `Decimal` de chaque fill reçu
        norm_fills = tuple(normalize_okx_fill(f, inst) for f in fill_list)

        async with self._service_lock:
            upd = await self._repository.apply_fills(
                instrument=inst,
                fills=fill_list,
                internal_uid=internal_uid,
                ord_id=ord_id,
                cl_ord_id=cl_ord_id,
                expect_complete_fills=expect_complete_fills,
                trading_mode=self._trading_mode,
                exchange=self._exchange,
                processed_at_ms=processed_at_ms,
                _before_commit_hook=_before_commit_hook,
                _after_commit_hook=_after_commit_hook,
            )
            await self._sync_committed_order_to_memory(
                internal_uid=upd.snapshot.identity.internal_uid,
                instrument=inst,
            )
            return self._build_result_from_update(upd, normalized_fills=norm_fills)

    async def ingest_order_event(
        self,
        order: OkxOrderData,
        *,
        fills: Iterable[OkxFillData] | None = None,
        internal_uid: str = "",
        expect_complete_fills: bool | None = None,
        auto_register_unknown: bool = False,
        processed_at_ms: int | None = None,
        _before_commit_hook: Callable[[sqlite3.Connection], None] | None = None,
        _after_commit_hook: Callable[[], None] | None = None,
    ) -> OrderExecutionIntegrationResult:
        """
        Traite un événement d'ordre simulé accompagné de zéro ou plusieurs fills :
        1. Normalise les fills fournis via `normalize_okx_fill` (B2.2.2) lorsqu'ils appartiennent à l'instrument.
        2. Exécute la réconciliation B2.2.2 et la transition d'état B2.2.3 dans une transaction atomique SQLite B2.2.4.
        3. Synchronise le registre en mémoire uniquement après le `COMMIT`.
        """
        inst = self.get_instrument(order.inst_id)
        fill_list = list(fills) if fills is not None else None
        resolved_expect_complete = (fill_list is not None) if expect_complete_fills is None else expect_complete_fills

        norm_fills: list[NormalizedFillEvent] = []
        if fill_list is not None:
            for f in fill_list:
                if f.inst_id.strip().upper() == inst.inst_id:
                    norm_fills.append(normalize_okx_fill(f, inst))

        async with self._service_lock:
            upd = await self._repository.apply_exchange_update(
                instrument=inst,
                order=order,
                fills=fill_list,
                internal_uid=internal_uid,
                expect_complete_fills=resolved_expect_complete,
                auto_register_unknown=auto_register_unknown,
                trading_mode=self._trading_mode,
                exchange=self._exchange,
                processed_at_ms=processed_at_ms,
                _before_commit_hook=_before_commit_hook,
                _after_commit_hook=_after_commit_hook,
            )
            await self._sync_committed_order_to_memory(
                internal_uid=upd.snapshot.identity.internal_uid,
                instrument=inst,
            )
            return self._build_result_from_update(upd, normalized_fills=tuple(norm_fills))

    # --------------------------------------------------------------------------
    # Accesseurs d'état mémoire et d'audit SQLite
    # --------------------------------------------------------------------------

    def get_memory_snapshot(
        self,
        *,
        inst_id: str,
        ord_id: str = "",
        cl_ord_id: str = "",
    ) -> OrderLifecycleSnapshot | None:
        machine = self._registry.find_machine(
            inst_id=inst_id,
            ord_id=ord_id,
            cl_ord_id=cl_ord_id,
            trading_mode=self._trading_mode,
            exchange=self._exchange,
        )
        return machine.snapshot() if machine is not None else None

    async def get_persisted_transitions(self, internal_uid: str) -> tuple[PersistedTransitionRow, ...]:
        return await self._repository.get_order_transitions(internal_uid)

    async def get_persisted_fills(
        self,
        *,
        internal_uid: str | None = None,
    ) -> tuple[PersistedFillRow, ...]:
        return await self._repository.get_processed_fills(
            internal_uid=internal_uid,
            trading_mode=self._trading_mode,
            exchange=self._exchange,
        )
