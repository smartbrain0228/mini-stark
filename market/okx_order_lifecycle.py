"""
market/okx_order_lifecycle.py

Machine à états déterministe et registre de cycle de vie des ordres OKX V5 SWAP
(Lot STARK — OKX B2.2.3 — Python uniquement).

Responsabilités :
1. Gérer explicitement les 10 états du cycle de vie d'un ordre OKX SWAP :
   `CREATED`, `PENDING`, `PARTIALLY_FILLED`, `FILLED`, `CANCEL_PENDING`,
   `CANCELED`, `REJECTED`, `EXPIRED`, `UNKNOWN`, `INCONSISTENT`.
2. Appliquer une matrice stricte de transitions autorisées (`ALLOWED_STATE_TRANSITIONS`) :
   - Aucune régression d'un état avancé vers un état antérieur.
   - Aucun passage à `FILLED` sur simple acceptation d'ordre : `FILLED` exige une
     confirmation de réconciliation complète via `market/okx_reconciliation.py` (B2.2.2).
   - Aucun retour silencieux de `INCONSISTENT` vers `FILLED` ou tout autre état sain.
   - Protection stricte des états terminaux (`FILLED`, `CANCELED`, `REJECTED`, `EXPIRED`).
3. Respecter l'invariant comptable exact en `Decimal` (zéro `float`) :
   `requested_contracts == executed_contracts + remaining_active_contracts + canceled_unfilled_contracts`
   tout en préservant intégralement les fills, quantités base, prix moyen pondéré,
   commissions par devise et rebates en cas d'annulation ou d'expiration après exécution partielle.
4. Garantir l'identité stable et l'idempotence (`exchange`, `trading_mode`, `inst_id`,
   `ord_id`, `cl_ord_id`) :
   - Enrichissement progressif sans écrasement silencieux lorsque `ord_id` ou `cl_ord_id`
     est temporairement absent.
   - Détection explicite des conflits d'identité (`OkxOrderIdentityConflictError`).
   - Verrouillage strict `trading_mode == 'demo'` et `exchange == 'OKX'` (interdiction LIVE).
5. Préparer la reprise par sérialisation d'état en mémoire (`export_checkpoint` /
   `from_checkpoint`), sans modifier aucune base SQLite dans B2.2.3.
   NOTE : La sérialisation mémoire ne constitue PAS à elle seule une persistance durable
   sur disque ; la persistance transactionnelle SQLite WAL cible (`data/exchange_journal_outbox.db`)
   est documentée pour l'étape dédiée ultérieure.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal, localcontext
from enum import Enum
from types import MappingProxyType
from typing import Any, Iterable, Mapping
from uuid import uuid4

from config.trading_mode import TradingEnvironment
from market.okx_futures_gateway import OkxConfigurationError, OkxGatewayError
from market.okx_instruments import (
    OkxInvalidInstrumentError,
    OkxSwapInstrument,
    contracts_to_base_quantity,
    parse_positive_decimal,
    parse_strict_decimal,
)
from market.okx_models import OkxFillData, OkxOrderData
from market.okx_reconciliation import (
    AggregatedFillsSummary,
    NormalizedOrderState,
    OkxMultiCurrencyFeeError,
    OkxOrderFillAggregator,
    OkxReconciliationError,
    OrderReconciliationResult,
    ReconciliationStatus,
    build_fill_uid,
    reconcile_order_and_fills,
)


# ==============================================================================
# Exceptions spécialisées B2.2.3
# ==============================================================================


class OkxLifecycleError(OkxGatewayError, ValueError):
    """Erreur de base de la machine à états du cycle de vie des ordres OKX."""


class OkxLifecycleSecurityError(OkxLifecycleError, OkxConfigurationError):
    """Violation d'une règle de sécurité (ex. tentative d'utilisation du mode LIVE)."""


class OkxOrderIdentityError(OkxLifecycleError):
    """Identifiants d'ordre incomplets ou invalides."""


class OkxOrderIdentityConflictError(OkxOrderIdentityError):
    """Contradiction entre deux identités d'ordre (tentative d'écrasement d'ordId/clOrdId)."""


class OkxInvalidTransitionError(OkxLifecycleError):
    """Transition d'état explicitement interdite."""


# ==============================================================================
# États du cycle de vie et table explicite des transitions autorisées
# ==============================================================================


class OrderLifecycleState(str, Enum):
    """États distincts du cycle de vie d'un ordre OKX SWAP dans Stark."""

    CREATED = "CREATED"
    PENDING = "PENDING"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCEL_PENDING = "CANCEL_PENDING"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"
    UNKNOWN = "UNKNOWN"
    INCONSISTENT = "INCONSISTENT"


TERMINAL_LIFECYCLE_STATES: frozenset[OrderLifecycleState] = frozenset(
    {
        OrderLifecycleState.FILLED,
        OrderLifecycleState.CANCELED,
        OrderLifecycleState.REJECTED,
        OrderLifecycleState.EXPIRED,
    }
)

ACTIVE_BOOK_LIFECYCLE_STATES: frozenset[OrderLifecycleState] = frozenset(
    {
        OrderLifecycleState.CREATED,
        OrderLifecycleState.PENDING,
        OrderLifecycleState.PARTIALLY_FILLED,
        OrderLifecycleState.CANCEL_PENDING,
        OrderLifecycleState.UNKNOWN,
    }
)

# Matrice complète et exhaustive des transitions autorisées (toute autre paire est interdite).
# Note critique : `INCONSISTENT` n'autorise aucune sortie automatique vers `FILLED` ou un autre état.
ALLOWED_STATE_TRANSITIONS: Mapping[OrderLifecycleState, frozenset[OrderLifecycleState]] = MappingProxyType(
    {
        OrderLifecycleState.CREATED: frozenset(
            {
                OrderLifecycleState.CREATED,
                OrderLifecycleState.PENDING,
                OrderLifecycleState.PARTIALLY_FILLED,
                OrderLifecycleState.FILLED,
                OrderLifecycleState.CANCEL_PENDING,
                OrderLifecycleState.CANCELED,
                OrderLifecycleState.REJECTED,
                OrderLifecycleState.EXPIRED,
                OrderLifecycleState.UNKNOWN,
                OrderLifecycleState.INCONSISTENT,
            }
        ),
        OrderLifecycleState.UNKNOWN: frozenset(
            {
                OrderLifecycleState.UNKNOWN,
                OrderLifecycleState.PENDING,
                OrderLifecycleState.PARTIALLY_FILLED,
                OrderLifecycleState.FILLED,
                OrderLifecycleState.CANCEL_PENDING,
                OrderLifecycleState.CANCELED,
                OrderLifecycleState.REJECTED,
                OrderLifecycleState.EXPIRED,
                OrderLifecycleState.INCONSISTENT,
            }
        ),
        OrderLifecycleState.PENDING: frozenset(
            {
                OrderLifecycleState.PENDING,
                OrderLifecycleState.PARTIALLY_FILLED,
                OrderLifecycleState.FILLED,
                OrderLifecycleState.CANCEL_PENDING,
                OrderLifecycleState.CANCELED,
                OrderLifecycleState.EXPIRED,
                OrderLifecycleState.INCONSISTENT,
            }
        ),
        OrderLifecycleState.PARTIALLY_FILLED: frozenset(
            {
                OrderLifecycleState.PARTIALLY_FILLED,
                OrderLifecycleState.FILLED,
                OrderLifecycleState.CANCEL_PENDING,
                OrderLifecycleState.CANCELED,
                OrderLifecycleState.EXPIRED,
                OrderLifecycleState.INCONSISTENT,
            }
        ),
        OrderLifecycleState.CANCEL_PENDING: frozenset(
            {
                OrderLifecycleState.CANCEL_PENDING,
                OrderLifecycleState.CANCELED,
                OrderLifecycleState.FILLED,
                OrderLifecycleState.EXPIRED,
                OrderLifecycleState.INCONSISTENT,
            }
        ),
        OrderLifecycleState.FILLED: frozenset(
            {
                OrderLifecycleState.FILLED,
                OrderLifecycleState.INCONSISTENT,
            }
        ),
        OrderLifecycleState.CANCELED: frozenset(
            {
                OrderLifecycleState.CANCELED,
                OrderLifecycleState.INCONSISTENT,
            }
        ),
        OrderLifecycleState.REJECTED: frozenset(
            {
                OrderLifecycleState.REJECTED,
                OrderLifecycleState.INCONSISTENT,
            }
        ),
        OrderLifecycleState.EXPIRED: frozenset(
            {
                OrderLifecycleState.EXPIRED,
                OrderLifecycleState.INCONSISTENT,
            }
        ),
        OrderLifecycleState.INCONSISTENT: frozenset(
            {
                OrderLifecycleState.INCONSISTENT,
            }
        ),
    }
)


def is_transition_allowed(
    from_state: OrderLifecycleState,
    to_state: OrderLifecycleState,
) -> bool:
    """Vérifie si la transition `from_state -> to_state` est autorisée par la matrice B2.2.3."""
    allowed = ALLOWED_STATE_TRANSITIONS.get(from_state)
    if allowed is None:
        return False
    return to_state in allowed


# ==============================================================================
# Validation stricte Decimal & identifiants (zéro float, LIVE interdit)
# ==============================================================================


def _req_dec(value: Any, field_name: str) -> Decimal:
    return parse_strict_decimal(value, field_name, error_cls=OkxLifecycleError)


def _req_pos_dec(value: Any, field_name: str) -> Decimal:
    return parse_positive_decimal(value, field_name, error_cls=OkxLifecycleError)


def _req_opt_dec(value: Any, field_name: str) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, str) and not value.strip():
        return None
    return parse_strict_decimal(value, field_name, error_cls=OkxLifecycleError)


def _req_opt_ts(value: Any, field_name: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or isinstance(value, float):
        raise OkxLifecycleError(f"Type interdit '{type(value).__name__}' pour '{field_name}'.")
    try:
        ts_val = int(value)
    except (TypeError, ValueError) as exc:
        raise OkxLifecycleError(f"Horodatage invalide pour '{field_name}' : {value!r}") from exc
    if ts_val < 0:
        raise OkxLifecycleError(f"Horodatage négatif interdit pour '{field_name}' : {ts_val}")
    return ts_val


def _norm_dec(val: Decimal) -> Decimal:
    if val == Decimal("0"):
        return Decimal("0")
    normalized = val.normalize()
    sign, digits, exponent = normalized.as_tuple()
    if isinstance(exponent, int) and exponent > 0:
        return Decimal((sign, digits + (0,) * exponent, 0))
    return normalized


def _validate_trading_mode(raw_mode: str | TradingEnvironment) -> str:
    if isinstance(raw_mode, TradingEnvironment):
        mode = raw_mode.value.strip().lower()
    elif isinstance(raw_mode, str):
        mode = raw_mode.strip().lower()
    else:
        raise OkxOrderIdentityError(f"trading_mode invalide : {raw_mode!r}")

    if not mode:
        raise OkxOrderIdentityError("trading_mode ne peut pas être vide.")
    if mode == "live":
        raise OkxLifecycleSecurityError(
            "SÉCURITÉ ABORT : trading_mode='live' est strictement interdit dans OKX B2.2.3."
        )
    if mode != "demo":
        raise OkxOrderIdentityError(
            f"trading_mode='{mode}' non autorisé pour le cycle de vie OKX privé (attendu : 'demo')."
        )
    return mode


def _validate_exchange(raw_exchange: str) -> str:
    if not isinstance(raw_exchange, str) or not raw_exchange.strip():
        raise OkxOrderIdentityError("exchange ne peut pas être vide.")
    ex = raw_exchange.strip().upper()
    if ex != "OKX":
        raise OkxOrderIdentityError(f"exchange='{ex}' invalide pour OkxOrderStateMachine (attendu : 'OKX').")
    return ex


def _is_okx_order_expiration(order: OkxOrderData) -> bool:
    """
    Détecte si un snapshot d'ordre OKX correspond à une expiration (`EXPIRED`)
    plutôt qu'à une annulation standard (`CANCELED`).
    """
    st = order.state.strip().lower()
    if st == "expired":
        return True
    if st in ("canceled", "mmp_canceled"):
        reason = order.cancel_source_reason.strip().lower()
        source = order.cancel_source.strip().lower()
        if "expir" in reason or source in ("expired", "gtd_expired", "ioc_expired", "fok_expired"):
            return True
    return False


# ==============================================================================
# Modèles immuables d'identité, de transition, de snapshot et de résultat
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OrderIdentity:
    """
    Identité stable d'un ordre OKX tenant compte de `(exchange, trading_mode, inst_id, ord_id, cl_ord_id)`
    ainsi que de sa corrélation métier Stark (`slot_id`, `client_trade_uid`, `algo_id`,
    `attach_algo_cl_ord_id`, `order_role`).
    Gère l'absence temporaire de `ord_id` (avant ACK exchange) ou de `cl_ord_id` (ordre découvert par REST),
    en interdisant que les deux soient simultanément vides et en refusant tout écrasement contradictoire.
    """

    exchange: str
    trading_mode: str
    inst_id: str
    ord_id: str = ""
    cl_ord_id: str = ""
    internal_uid: str = ""
    slot_id: str = ""
    client_trade_uid: str = ""
    algo_id: str = ""
    attach_algo_cl_ord_id: str = ""
    order_role: str = ""

    def __post_init__(self) -> None:
        ex = _validate_exchange(self.exchange)
        mode = _validate_trading_mode(self.trading_mode)
        if not isinstance(self.inst_id, str) or not self.inst_id.strip():
            raise OkxOrderIdentityError("inst_id est obligatoire dans OrderIdentity.")
        inst = self.inst_id.strip().upper()
        for f_name, f_val in (
            ("ord_id", self.ord_id),
            ("cl_ord_id", self.cl_ord_id),
            ("slot_id", self.slot_id),
            ("client_trade_uid", self.client_trade_uid),
            ("algo_id", self.algo_id),
            ("attach_algo_cl_ord_id", self.attach_algo_cl_ord_id),
            ("order_role", self.order_role),
        ):
            if not isinstance(f_val, str):
                raise OkxOrderIdentityError(f"{f_name} doit être une chaîne de caractères.")

        oid = self.ord_id.strip()
        cid = self.cl_ord_id.strip()
        if not oid and not cid:
            raise OkxOrderIdentityError(
                f"Identifiants d'ordre incomplets sur '{inst}' : au moins 'ord_id' ou 'cl_ord_id' est requis."
            )
        uid = self.internal_uid.strip() if self.internal_uid else f"okx-{mode}-{inst}-{uuid4().hex[:12]}"
        clean_role = self.order_role.strip().lower()
        if clean_role and clean_role not in ("entry", "exit"):
            raise OkxOrderIdentityError(
                f"order_role invalide '{self.order_role}' (attendu 'entry', 'exit' ou '')."
            )

        object.__setattr__(self, "exchange", ex)
        object.__setattr__(self, "trading_mode", mode)
        object.__setattr__(self, "inst_id", inst)
        object.__setattr__(self, "ord_id", oid)
        object.__setattr__(self, "cl_ord_id", cid)
        object.__setattr__(self, "internal_uid", uid)
        object.__setattr__(self, "slot_id", self.slot_id.strip())
        object.__setattr__(self, "client_trade_uid", self.client_trade_uid.strip())
        object.__setattr__(self, "algo_id", self.algo_id.strip())
        object.__setattr__(self, "attach_algo_cl_ord_id", self.attach_algo_cl_ord_id.strip())
        object.__setattr__(self, "order_role", clean_role)

    def merge_identifiers(
        self,
        *,
        exchange: str | None = None,
        trading_mode: str | TradingEnvironment | None = None,
        inst_id: str | None = None,
        ord_id: str | None = None,
        cl_ord_id: str | None = None,
        slot_id: str | None = None,
        client_trade_uid: str | None = None,
        algo_id: str | None = None,
        attach_algo_cl_ord_id: str | None = None,
        order_role: str | None = None,
    ) -> OrderIdentity:
        """
        Enrichit les identifiants temporairement vides (`ord_id`, `cl_ord_id`, `algo_id`, etc.),
        tout en levant `OkxOrderIdentityConflictError` en cas de contradiction avec un identifiant déjà lié.
        Empêche notamment qu'un ordre soit rattaché à deux `slot_id` ou deux `client_trade_uid` distincts.
        """
        if exchange is not None and _validate_exchange(exchange) != self.exchange:
            raise OkxOrderIdentityConflictError(
                f"Conflit d'exchange : '{exchange}' vs '{self.exchange}'."
            )
        if trading_mode is not None and _validate_trading_mode(trading_mode) != self.trading_mode:
            raise OkxOrderIdentityConflictError(
                f"Conflit de trading_mode : '{trading_mode}' vs '{self.trading_mode}'."
            )
        if inst_id is not None and inst_id.strip().upper() != self.inst_id:
            raise OkxOrderIdentityConflictError(
                f"Conflit d'inst_id sur l'ordre '{self.internal_uid}' : "
                f"reçu '{inst_id.strip().upper()}' vs existant '{self.inst_id}'."
            )

        incoming_oid = ord_id.strip() if ord_id is not None else ""
        incoming_cid = cl_ord_id.strip() if cl_ord_id is not None else ""
        incoming_slot = slot_id.strip() if slot_id is not None else ""
        incoming_trade_uid = client_trade_uid.strip() if client_trade_uid is not None else ""
        incoming_algo_id = algo_id.strip() if algo_id is not None else ""
        incoming_algo_cl = attach_algo_cl_ord_id.strip() if attach_algo_cl_ord_id is not None else ""
        incoming_role = order_role.strip().lower() if order_role is not None else ""

        for label, cur_val, inc_val in (
            ("ord_id", self.ord_id, incoming_oid),
            ("cl_ord_id", self.cl_ord_id, incoming_cid),
            ("slot_id", self.slot_id, incoming_slot),
            ("client_trade_uid", self.client_trade_uid, incoming_trade_uid),
            ("algo_id", self.algo_id, incoming_algo_id),
            ("attach_algo_cl_ord_id", self.attach_algo_cl_ord_id, incoming_algo_cl),
            ("order_role", self.order_role, incoming_role),
        ):
            if cur_val and inc_val and inc_val != cur_val:
                raise OkxOrderIdentityConflictError(
                    f"Conflit sur '{label}' pour l'ordre '{self.internal_uid}' ('{self.inst_id}') : "
                    f"existant='{cur_val}' vs reçu='{inc_val}'."
                )

        merged_oid = self.ord_id or incoming_oid
        merged_cid = self.cl_ord_id or incoming_cid
        merged_slot = self.slot_id or incoming_slot
        merged_trade = self.client_trade_uid or incoming_trade_uid
        merged_algo = self.algo_id or incoming_algo_id
        merged_algo_cl = self.attach_algo_cl_ord_id or incoming_algo_cl
        merged_role = self.order_role or incoming_role

        if (
            merged_oid == self.ord_id
            and merged_cid == self.cl_ord_id
            and merged_slot == self.slot_id
            and merged_trade == self.client_trade_uid
            and merged_algo == self.algo_id
            and merged_algo_cl == self.attach_algo_cl_ord_id
            and merged_role == self.order_role
        ):
            return self

        return OrderIdentity(
            exchange=self.exchange,
            trading_mode=self.trading_mode,
            inst_id=self.inst_id,
            ord_id=merged_oid,
            cl_ord_id=merged_cid,
            internal_uid=self.internal_uid,
            slot_id=merged_slot,
            client_trade_uid=merged_trade,
            algo_id=merged_algo,
            attach_algo_cl_ord_id=merged_algo_cl,
            order_role=merged_role,
        )

    def to_checkpoint_dict(self) -> dict[str, str]:
        return {
            "exchange": self.exchange,
            "trading_mode": self.trading_mode,
            "inst_id": self.inst_id,
            "ord_id": self.ord_id,
            "cl_ord_id": self.cl_ord_id,
            "internal_uid": self.internal_uid,
            "slot_id": self.slot_id,
            "client_trade_uid": self.client_trade_uid,
            "algo_id": self.algo_id,
            "attach_algo_cl_ord_id": self.attach_algo_cl_ord_id,
            "order_role": self.order_role,
        }

    @classmethod
    def from_checkpoint_dict(cls, data: Mapping[str, Any]) -> OrderIdentity:
        if not isinstance(data, Mapping):
            raise OkxOrderIdentityError("Checkpoint OrderIdentity invalide.")
        return cls(
            exchange=str(data.get("exchange", "")),
            trading_mode=str(data.get("trading_mode", "")),
            inst_id=str(data.get("inst_id", "")),
            ord_id=str(data.get("ord_id", "")),
            cl_ord_id=str(data.get("cl_ord_id", "")),
            internal_uid=str(data.get("internal_uid", "")),
            slot_id=str(data.get("slot_id", "")),
            client_trade_uid=str(data.get("client_trade_uid", "")),
            algo_id=str(data.get("algo_id", "")),
            attach_algo_cl_ord_id=str(data.get("attach_algo_cl_ord_id", "")),
            order_role=str(data.get("order_role", "")),
        )


@dataclass(frozen=True, slots=True)
class OrderStateTransition:
    """Entrée immuable de l'historique des transitions d'un ordre."""

    seq: int
    from_state: OrderLifecycleState | None
    to_state: OrderLifecycleState
    trigger: str
    reason: str
    executed_contracts: Decimal
    remaining_active_contracts: Decimal
    canceled_unfilled_contracts: Decimal
    reconciliation_version: int
    event_ts_ms: int | None

    def to_checkpoint_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "from_state": self.from_state.value if self.from_state is not None else None,
            "to_state": self.to_state.value,
            "trigger": self.trigger,
            "reason": self.reason,
            "executed_contracts": str(self.executed_contracts),
            "remaining_active_contracts": str(self.remaining_active_contracts),
            "canceled_unfilled_contracts": str(self.canceled_unfilled_contracts),
            "reconciliation_version": self.reconciliation_version,
            "event_ts_ms": self.event_ts_ms,
        }

    @classmethod
    def from_checkpoint_dict(cls, data: Mapping[str, Any]) -> OrderStateTransition:
        if not isinstance(data, Mapping):
            raise OkxLifecycleError("Entrée de transition invalide dans le checkpoint.")
        raw_from = data.get("from_state")
        return cls(
            seq=int(data["seq"]),
            from_state=OrderLifecycleState(str(raw_from)) if raw_from is not None else None,
            to_state=OrderLifecycleState(str(data["to_state"])),
            trigger=str(data["trigger"]),
            reason=str(data.get("reason", "")),
            executed_contracts=_req_dec(data.get("executed_contracts"), "transition.executed_contracts"),
            remaining_active_contracts=_req_dec(
                data.get("remaining_active_contracts"), "transition.remaining_active_contracts"
            ),
            canceled_unfilled_contracts=_req_dec(
                data.get("canceled_unfilled_contracts"), "transition.canceled_unfilled_contracts"
            ),
            reconciliation_version=int(data["reconciliation_version"]),
            event_ts_ms=_req_opt_ts(data.get("event_ts_ms"), "transition.event_ts_ms"),
        )


@dataclass(frozen=True, slots=True)
class OrderLifecycleSnapshot:
    """Vue complète, immuable et vérifiable de l'état courant et comptable d'un ordre OKX."""

    identity: OrderIdentity
    state: OrderLifecycleState
    side: str
    pos_side: str
    td_mode: str
    ord_type: str
    base_ccy: str
    quote_ccy: str
    settle_ccy: str
    requested_contracts: Decimal
    executed_contracts: Decimal
    remaining_active_contracts: Decimal
    canceled_unfilled_contracts: Decimal
    requested_base_quantity: Decimal | None
    executed_base_quantity: Decimal
    average_fill_price: Decimal | None
    requested_price: Decimal | None
    fees_by_ccy: Mapping[str, Decimal]
    rebates_by_ccy: Mapping[str, Decimal]
    gross_pnl: Decimal | None
    net_pnl: Decimal | None
    pnl_ccy: str
    fill_count: int
    duplicate_fill_count: int
    fill_uids: tuple[str, ...]
    accounting_invariant_satisfied: bool
    is_terminal: bool
    has_open_exposure: bool
    had_partial_fill_before_cancel: bool
    reconciliation_version: int
    last_reconciliation_status: ReconciliationStatus | None
    missing_data: tuple[str, ...]
    inconsistency_reasons: tuple[str, ...]
    created_at_ms: int | None
    first_fill_at_ms: int | None
    last_fill_at_ms: int | None
    last_order_u_time_ms: int | None
    terminal_at_ms: int | None
    updated_at_ms: int | None
    transition_history: tuple[OrderStateTransition, ...]

    def fee_paid_for(self, ccy: str) -> Decimal:
        return self.fees_by_ccy.get(ccy.strip().upper(), Decimal("0"))

    def rebate_earned_for(self, ccy: str) -> Decimal:
        return self.rebates_by_ccy.get(ccy.strip().upper(), Decimal("0"))


@dataclass(frozen=True, slots=True)
class LifecycleUpdateResult:
    """Résultat explicite d'un événement traité par `OkxOrderStateMachine`."""

    previous_state: OrderLifecycleState
    current_state: OrderLifecycleState
    state_changed: bool
    is_duplicate_event: bool
    is_stale_event: bool
    ignored_on_terminal: bool
    reconciliation_result: OrderReconciliationResult | None
    snapshot: OrderLifecycleSnapshot


# ==============================================================================
# Machine à états unitaire d'un ordre OKX SWAP
# ==============================================================================


class OkxOrderStateMachine:
    """
    Machine à états déterministe gérant le cycle de vie complet d'un ordre OKX SWAP.

    S'appuie sur `OkxOrderFillAggregator` et `reconcile_order_and_fills` (B2.2.2) pour :
    - Dédupliquer tous les fills par `billId` et `(instId, ordId, tradeId)`.
    - Calculer les quantités en actif de base, le prix moyen pondéré, les commissions/rebates
      et le PnL sans jamais passer par `float`.
    - Vérifier les invariants comptables et bloquer toute sortie silencieuse de `INCONSISTENT`.
    """

    CHECKPOINT_VERSION = 1

    def __init__(
        self,
        *,
        identity: OrderIdentity,
        instrument: OkxSwapInstrument,
        side: str,
        requested_contracts: Decimal | str | int,
        ord_type: str = "limit",
        td_mode: str = "isolated",
        pos_side: str = "",
        requested_price: Decimal | str | int | None = None,
        initial_state: OrderLifecycleState = OrderLifecycleState.CREATED,
        created_at_ms: int | None = None,
        aggregator: OkxOrderFillAggregator | None = None,
        _skip_initial_transition: bool = False,
    ) -> None:
        if not isinstance(instrument, OkxSwapInstrument):
            raise OkxInvalidInstrumentError("OkxSwapInstrument valide requis.")
        if identity.inst_id != instrument.inst_id:
            raise OkxOrderIdentityConflictError(
                f"Incohérence d'instrument : identity.inst_id='{identity.inst_id}' vs "
                f"instrument.inst_id='{instrument.inst_id}'."
            )
        if not _skip_initial_transition and initial_state not in (
            OrderLifecycleState.CREATED,
            OrderLifecycleState.UNKNOWN,
        ):
            raise OkxInvalidTransitionError(
                f"État initial '{initial_state.value}' interdit : seuls CREATED ou UNKNOWN sont permis à l'initialisation."
            )

        clean_side = side.strip().lower() if isinstance(side, str) else ""
        if clean_side not in ("buy", "sell"):
            raise OkxLifecycleError(f"side invalide '{side}' (attendu 'buy' ou 'sell').")

        req_contracts = _norm_dec(_req_pos_dec(requested_contracts, "requested_contracts"))
        req_px = _req_opt_dec(requested_price, "requested_price")
        if req_px is not None:
            if req_px <= Decimal("0"):
                raise OkxLifecycleError(f"requested_price doit être > 0 (reçu : {req_px}).")
            req_px = _norm_dec(req_px)

        c_ts = _req_opt_ts(created_at_ms, "created_at_ms")

        self._identity: OrderIdentity = identity
        self._instrument: OkxSwapInstrument = instrument
        self._side: str = clean_side
        self._pos_side: str = pos_side.strip().lower()
        self._td_mode: str = td_mode.strip().lower()
        self._ord_type: str = ord_type.strip().lower()

        self._requested_contracts: Decimal = req_contracts
        self._requested_price: Decimal | None = req_px
        self._requested_base_qty: Decimal | None = self._compute_requested_base_qty(req_contracts, req_px)

        self._state: OrderLifecycleState = initial_state
        self._executed_contracts: Decimal = Decimal("0")
        self._remaining_active_contracts: Decimal = req_contracts
        self._canceled_unfilled_contracts: Decimal = Decimal("0")
        self._executed_base_quantity: Decimal = Decimal("0")
        self._average_fill_price: Decimal | None = None

        self._fees_by_ccy: dict[str, Decimal] = {}
        self._rebates_by_ccy: dict[str, Decimal] = {}
        self._gross_pnl: Decimal | None = None
        self._net_pnl: Decimal | None = None

        self._aggregator: OkxOrderFillAggregator = (
            aggregator if aggregator is not None else OkxOrderFillAggregator()
        )
        self._known_fill_uids: list[str] = []
        self._duplicate_fill_count: int = 0

        self._last_order_data: OkxOrderData | None = None
        self._last_order_signature: tuple[Any, ...] | None = None
        self._reconciliation_version: int = 0
        self._last_reconciliation_status: ReconciliationStatus | None = None
        self._missing_data: tuple[str, ...] = ()
        self._inconsistency_reasons: list[str] = []

        self._created_at_ms: int | None = c_ts
        self._first_fill_at_ms: int | None = None
        self._last_fill_at_ms: int | None = None
        self._last_order_u_time_ms: int | None = None
        self._terminal_at_ms: int | None = None
        self._updated_at_ms: int | None = c_ts
        self._transitions: list[OrderStateTransition] = []

        if not _skip_initial_transition:
            self._reconciliation_version = 1
            self._transitions.append(
                OrderStateTransition(
                    seq=1,
                    from_state=None,
                    to_state=initial_state,
                    trigger="CREATE",
                    reason="Initialisation locale de l'ordre",
                    executed_contracts=self._executed_contracts,
                    remaining_active_contracts=self._remaining_active_contracts,
                    canceled_unfilled_contracts=self._canceled_unfilled_contracts,
                    reconciliation_version=self._reconciliation_version,
                    event_ts_ms=c_ts,
                )
            )

    @classmethod
    def create(
        cls,
        *,
        instrument: OkxSwapInstrument,
        side: str,
        requested_contracts: Decimal | str | int,
        cl_ord_id: str = "",
        ord_id: str = "",
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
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
        aggregator: OkxOrderFillAggregator | None = None,
    ) -> OkxOrderStateMachine:
        """Crée une nouvelle machine à états pour un ordre OKX Demo."""
        identity = OrderIdentity(
            exchange=exchange,
            trading_mode=_validate_trading_mode(trading_mode),
            inst_id=instrument.inst_id if isinstance(instrument, OkxSwapInstrument) else "",
            ord_id=ord_id,
            cl_ord_id=cl_ord_id,
            internal_uid=internal_uid,
            slot_id=slot_id,
            client_trade_uid=client_trade_uid,
            algo_id=algo_id,
            attach_algo_cl_ord_id=attach_algo_cl_ord_id,
            order_role=order_role,
        )
        return cls(
            identity=identity,
            instrument=instrument,
            side=side,
            requested_contracts=requested_contracts,
            ord_type=ord_type,
            td_mode=td_mode,
            pos_side=pos_side,
            requested_price=requested_price,
            initial_state=initial_state,
            created_at_ms=created_at_ms,
            aggregator=aggregator,
        )

    def _compute_requested_base_qty(
        self,
        contracts: Decimal,
        req_px: Decimal | None,
    ) -> Decimal | None:
        if self._instrument.is_base_valued_contract:
            return contracts_to_base_quantity(
                self._instrument,
                contracts,
                validate_contracts=False,
                require_live=False,
            )
        if req_px is not None:
            return contracts_to_base_quantity(
                self._instrument,
                contracts,
                reference_price=req_px,
                validate_contracts=False,
                require_live=False,
            )
        return None

    @property
    def identity(self) -> OrderIdentity:
        return self._identity

    @property
    def instrument(self) -> OkxSwapInstrument:
        return self._instrument

    @property
    def state(self) -> OrderLifecycleState:
        return self._state

    @property
    def is_terminal(self) -> bool:
        return self._state in TERMINAL_LIFECYCLE_STATES

    def check_accounting_invariant(self) -> bool:
        """
        Vérifie l'invariant comptable exact en `Decimal` :
        `requested_contracts == executed_contracts + remaining_active_contracts + canceled_unfilled_contracts`
        avec chacune des grandeurs `>= 0`.
        """
        if (
            self._executed_contracts < Decimal("0")
            or self._remaining_active_contracts < Decimal("0")
            or self._canceled_unfilled_contracts < Decimal("0")
        ):
            return False
        with localcontext() as ctx:
            ctx.prec = 50
            total = (
                self._executed_contracts
                + self._remaining_active_contracts
                + self._canceled_unfilled_contracts
            )
            return total == self._requested_contracts

    def snapshot(self) -> OrderLifecycleSnapshot:
        """Retourne un snapshot immuable complet de l'état courant de l'ordre."""
        invariant_ok = self.check_accounting_invariant()
        return OrderLifecycleSnapshot(
            identity=self._identity,
            state=self._state,
            side=self._side,
            pos_side=self._pos_side,
            td_mode=self._td_mode,
            ord_type=self._ord_type,
            base_ccy=self._instrument.base_ccy,
            quote_ccy=self._instrument.quote_ccy,
            settle_ccy=self._instrument.settle_ccy,
            requested_contracts=self._requested_contracts,
            executed_contracts=self._executed_contracts,
            remaining_active_contracts=self._remaining_active_contracts,
            canceled_unfilled_contracts=self._canceled_unfilled_contracts,
            requested_base_quantity=self._requested_base_qty,
            executed_base_quantity=self._executed_base_quantity,
            average_fill_price=self._average_fill_price,
            requested_price=self._requested_price,
            fees_by_ccy=MappingProxyType(dict(sorted(self._fees_by_ccy.items()))),
            rebates_by_ccy=MappingProxyType(dict(sorted(self._rebates_by_ccy.items()))),
            gross_pnl=self._gross_pnl,
            net_pnl=self._net_pnl,
            pnl_ccy=self._instrument.settle_ccy,
            fill_count=len(self._known_fill_uids),
            duplicate_fill_count=self._duplicate_fill_count,
            fill_uids=tuple(self._known_fill_uids),
            accounting_invariant_satisfied=invariant_ok,
            is_terminal=self.is_terminal,
            has_open_exposure=(self._executed_contracts > Decimal("0")),
            had_partial_fill_before_cancel=(
                self._state in (OrderLifecycleState.CANCELED, OrderLifecycleState.EXPIRED)
                and self._executed_contracts > Decimal("0")
            ),
            reconciliation_version=self._reconciliation_version,
            last_reconciliation_status=self._last_reconciliation_status,
            missing_data=self._missing_data,
            inconsistency_reasons=tuple(self._inconsistency_reasons),
            created_at_ms=self._created_at_ms,
            first_fill_at_ms=self._first_fill_at_ms,
            last_fill_at_ms=self._last_fill_at_ms,
            last_order_u_time_ms=self._last_order_u_time_ms,
            terminal_at_ms=self._terminal_at_ms,
            updated_at_ms=self._updated_at_ms,
            transition_history=tuple(self._transitions),
        )

    def _update_Accounting_buckets_for_state(self, target_state: OrderLifecycleState) -> None:
        """
        Met à jour `(remaining_active_contracts, canceled_unfilled_contracts)` selon `target_state`
        sans jamais modifier `executed_contracts` ni masquer un dépassement (`executed > requested`).
        """
        with localcontext() as ctx:
            ctx.prec = 50
            unfilled = _norm_dec(max(Decimal("0"), self._requested_contracts - self._executed_contracts))

        if target_state in ACTIVE_BOOK_LIFECYCLE_STATES:
            self._remaining_active_contracts = unfilled
            self._canceled_unfilled_contracts = Decimal("0")
        elif target_state == OrderLifecycleState.FILLED:
            self._remaining_active_contracts = Decimal("0")
            self._canceled_unfilled_contracts = Decimal("0")
        elif target_state in (
            OrderLifecycleState.CANCELED,
            OrderLifecycleState.EXPIRED,
            OrderLifecycleState.REJECTED,
        ):
            self._remaining_active_contracts = Decimal("0")
            self._canceled_unfilled_contracts = unfilled
        elif target_state == OrderLifecycleState.INCONSISTENT:
            # En quarantaine INCONSISTENT, si l'ordre était déjà terminal ou si executed >= requested,
            # aucune quantité active ne reste sur le carnet.
            if self._executed_contracts >= self._requested_contracts:
                self._remaining_active_contracts = Decimal("0")
                self._canceled_unfilled_contracts = Decimal("0")
            elif self._terminal_at_ms is not None:
                self._remaining_active_contracts = Decimal("0")
                self._canceled_unfilled_contracts = unfilled
            else:
                self._remaining_active_contracts = unfilled
                self._canceled_unfilled_contracts = Decimal("0")

    def _record_inconsistency_reason(self, reason: str) -> None:
        clean = reason.strip()
        if clean and clean not in self._inconsistency_reasons:
            self._inconsistency_reasons.append(clean)

    def _apply_transition(
        self,
        *,
        to_state: OrderLifecycleState,
        trigger: str,
        reason: str,
        event_ts_ms: int | None = None,
        bump_version: bool = True,
    ) -> bool:
        """
        Exécute une transition vérifiée contre `ALLOWED_STATE_TRANSITIONS`.
        Si la transition demandée est interdite, bascule l'ordre en `INCONSISTENT`
        (ou lève `OkxInvalidTransitionError` si `INCONSISTENT` tente de sortir).
        """
        prev_state = self._state
        if not is_transition_allowed(prev_state, to_state):
            # Interdiction stricte : aucun retour silencieux depuis INCONSISTENT
            if prev_state == OrderLifecycleState.INCONSISTENT:
                self._record_inconsistency_reason(
                    f"Tentative bloquée de sortie silencieuse d'INCONSISTENT vers {to_state.value} ({trigger})."
                )
                return False
            self._record_inconsistency_reason(
                f"Transition interdite {prev_state.value} -> {to_state.value} ({trigger}: {reason})."
            )
            to_state = OrderLifecycleState.INCONSISTENT

        self._update_Accounting_buckets_for_state(to_state)

        # Vérifier l'invariant comptable avant de confirmer un état sain
        if to_state != OrderLifecycleState.INCONSISTENT and not self.check_accounting_invariant():
            self._record_inconsistency_reason(
                f"Violation de l'invariant comptable dans {to_state.value} : "
                f"requested={self._requested_contracts}, executed={self._executed_contracts}, "
                f"active={self._remaining_active_contracts}, canceled_unfilled={self._canceled_unfilled_contracts}."
            )
            to_state = OrderLifecycleState.INCONSISTENT
            self._update_Accounting_buckets_for_state(to_state)

        if event_ts_ms is not None:
            if self._updated_at_ms is None or event_ts_ms >= self._updated_at_ms:
                self._updated_at_ms = event_ts_ms

        if to_state in TERMINAL_LIFECYCLE_STATES and self._terminal_at_ms is None:
            self._terminal_at_ms = event_ts_ms if event_ts_ms is not None else self._updated_at_ms

        state_changed = to_state != prev_state
        if bump_version:
            self._reconciliation_version += 1

        if state_changed:
            self._state = to_state
            self._transitions.append(
                OrderStateTransition(
                    seq=len(self._transitions) + 1,
                    from_state=prev_state,
                    to_state=to_state,
                    trigger=trigger,
                    reason=reason,
                    executed_contracts=self._executed_contracts,
                    remaining_active_contracts=self._remaining_active_contracts,
                    canceled_unfilled_contracts=self._canceled_unfilled_contracts,
                    reconciliation_version=self._reconciliation_version,
                    event_ts_ms=event_ts_ms,
                )
            )
        return state_changed

    def _sync_from_fills_summary(self, summary: AggregatedFillsSummary) -> None:
        """
        Synchronise les métriques d'exécution depuis le résumé idempotent des fills,
        sans jamais écraser à la baisse une exécution déjà comptabilisée.
        """
        self._known_fill_uids = [f.fill_uid for f in summary.fills]
        self._duplicate_fill_count = summary.duplicate_count

        if summary.first_fill_ts_ms is not None:
            self._first_fill_at_ms = summary.first_fill_ts_ms
        if summary.last_fill_ts_ms is not None:
            self._last_fill_at_ms = summary.last_fill_ts_ms
            if self._updated_at_ms is None or summary.last_fill_ts_ms > self._updated_at_ms:
                self._updated_at_ms = summary.last_fill_ts_ms

        if summary.fill_count > 0 and summary.executed_contracts >= self._executed_contracts:
            self._executed_contracts = summary.executed_contracts
            self._executed_base_quantity = summary.executed_qty
            self._average_fill_price = summary.average_fill_price
            self._fees_by_ccy = dict(summary.fees_by_ccy)
            self._rebates_by_ccy = dict(summary.rebates_by_ccy)
            self._gross_pnl = summary.gross_pnl
            self._net_pnl = summary.net_pnl
            if self._requested_base_qty is None and self._executed_contracts == self._requested_contracts:
                self._requested_base_qty = summary.executed_qty

    # --------------------------------------------------------------------------
    # Événements de cycle de vie locaux / accusés de réception
    # --------------------------------------------------------------------------

    def mark_accepted(
        self,
        *,
        ord_id: str = "",
        cl_ord_id: str = "",
        event_ts_ms: int | None = None,
    ) -> LifecycleUpdateResult:
        """
        Enregistre l'acceptation de l'ordre par OKX (ex. accusé de soumission ou carnet actif).
        Ne marque JAMAIS l'ordre comme `FILLED` sur simple acceptation.
        """
        ts = _req_opt_ts(event_ts_ms, "event_ts_ms")
        self._identity = self._identity.merge_identifiers(
            ord_id=ord_id or None,
            cl_ord_id=cl_ord_id or None,
        )
        prev = self._state

        if prev == OrderLifecycleState.INCONSISTENT:
            self._record_inconsistency_reason("mark_accepted reçu sur un ordre déjà INCONSISTENT.")
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        if prev == OrderLifecycleState.REJECTED:
            self._record_inconsistency_reason("Contradiction : mark_accepted reçu après REJECTED.")
            changed = self._apply_transition(
                to_state=OrderLifecycleState.INCONSISTENT,
                trigger="MARK_ACCEPTED",
                reason="Contradiction acceptation après rejet",
                event_ts_ms=ts,
            )
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        if prev == OrderLifecycleState.PENDING:
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=True,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        # Si l'ordre est déjà plus avancé (PARTIALLY_FILLED, CANCEL_PENDING, FILLED, CANCELED, EXPIRED),
        # un ACK arrivé tardivement dans le désordre est ignoré sans régression.
        if prev in (
            OrderLifecycleState.PARTIALLY_FILLED,
            OrderLifecycleState.CANCEL_PENDING,
            OrderLifecycleState.FILLED,
            OrderLifecycleState.CANCELED,
            OrderLifecycleState.EXPIRED,
        ):
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=False,
                is_stale_event=True,
                ignored_on_terminal=(prev in TERMINAL_LIFECYCLE_STATES),
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        # CREATED ou UNKNOWN -> PENDING (ou PARTIALLY_FILLED si des fills étaient déjà arrivés)
        target = (
            OrderLifecycleState.PARTIALLY_FILLED
            if self._executed_contracts > Decimal("0")
            else OrderLifecycleState.PENDING
        )
        changed = self._apply_transition(
            to_state=target,
            trigger="MARK_ACCEPTED",
            reason="Ordre accepté sur le carnet OKX",
            event_ts_ms=ts,
        )
        return LifecycleUpdateResult(
            previous_state=prev,
            current_state=self._state,
            state_changed=changed,
            is_duplicate_event=False,
            is_stale_event=False,
            ignored_on_terminal=False,
            reconciliation_result=None,
            snapshot=self.snapshot(),
        )

    def mark_unknown(
        self,
        *,
        reason: str = "Statut exchange temporairement inconnu",
        event_ts_ms: int | None = None,
    ) -> LifecycleUpdateResult:
        """Marque un ordre en état `UNKNOWN` lorsqu'aucune confirmation n'a été reçue depuis `CREATED`."""
        ts = _req_opt_ts(event_ts_ms, "event_ts_ms")
        prev = self._state
        if prev == OrderLifecycleState.UNKNOWN:
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=True,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )
        if prev != OrderLifecycleState.CREATED:
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=False,
                is_stale_event=True,
                ignored_on_terminal=self.is_terminal,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )
        changed = self._apply_transition(
            to_state=OrderLifecycleState.UNKNOWN,
            trigger="MARK_UNKNOWN",
            reason=reason,
            event_ts_ms=ts,
        )
        return LifecycleUpdateResult(
            previous_state=prev,
            current_state=self._state,
            state_changed=changed,
            is_duplicate_event=False,
            is_stale_event=False,
            ignored_on_terminal=False,
            reconciliation_result=None,
            snapshot=self.snapshot(),
        )

    def request_cancel(
        self,
        *,
        reason: str = "Demande d'annulation initiée",
        event_ts_ms: int | None = None,
    ) -> LifecycleUpdateResult:
        """Passe un ordre actif (`CREATED`, `UNKNOWN`, `PENDING`, `PARTIALLY_FILLED`) en `CANCEL_PENDING`."""
        ts = _req_opt_ts(event_ts_ms, "event_ts_ms")
        prev = self._state

        if prev == OrderLifecycleState.INCONSISTENT:
            self._record_inconsistency_reason("request_cancel reçu sur un ordre déjà INCONSISTENT.")
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        if prev in (OrderLifecycleState.CANCEL_PENDING, OrderLifecycleState.CANCELED):
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=True,
                is_stale_event=False,
                ignored_on_terminal=(prev == OrderLifecycleState.CANCELED),
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        if prev in TERMINAL_LIFECYCLE_STATES:
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=True,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        changed = self._apply_transition(
            to_state=OrderLifecycleState.CANCEL_PENDING,
            trigger="REQUEST_CANCEL",
            reason=reason,
            event_ts_ms=ts,
        )
        return LifecycleUpdateResult(
            previous_state=prev,
            current_state=self._state,
            state_changed=changed,
            is_duplicate_event=False,
            is_stale_event=False,
            ignored_on_terminal=False,
            reconciliation_result=None,
            snapshot=self.snapshot(),
        )

    def mark_rejected(
        self,
        *,
        reason: str = "Ordre rejeté par OKX",
        ord_id: str = "",
        cl_ord_id: str = "",
        event_ts_ms: int | None = None,
    ) -> LifecycleUpdateResult:
        """Enregistre le rejet d'un ordre (`CREATED`/`UNKNOWN` sans fill -> `REJECTED`)."""
        ts = _req_opt_ts(event_ts_ms, "event_ts_ms")
        self._identity = self._identity.merge_identifiers(
            ord_id=ord_id or None,
            cl_ord_id=cl_ord_id or None,
        )
        prev = self._state

        if prev == OrderLifecycleState.INCONSISTENT:
            self._record_inconsistency_reason(f"mark_rejected reçu sur un ordre déjà INCONSISTENT ({reason}).")
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        if prev == OrderLifecycleState.REJECTED:
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=True,
                is_stale_event=False,
                ignored_on_terminal=True,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        if self._executed_contracts > Decimal("0") or prev not in (
            OrderLifecycleState.CREATED,
            OrderLifecycleState.UNKNOWN,
        ):
            self._record_inconsistency_reason(
                f"Contradiction : rejet reçu depuis l'état '{prev.value}' avec executed_contracts={self._executed_contracts}."
            )
            changed = self._apply_transition(
                to_state=OrderLifecycleState.INCONSISTENT,
                trigger="MARK_REJECTED",
                reason=reason,
                event_ts_ms=ts,
            )
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        changed = self._apply_transition(
            to_state=OrderLifecycleState.REJECTED,
            trigger="MARK_REJECTED",
            reason=reason,
            event_ts_ms=ts,
        )
        return LifecycleUpdateResult(
            previous_state=prev,
            current_state=self._state,
            state_changed=changed,
            is_duplicate_event=False,
            is_stale_event=False,
            ignored_on_terminal=False,
            reconciliation_result=None,
            snapshot=self.snapshot(),
        )

    def mark_expired(
        self,
        *,
        reason: str = "Ordre expiré",
        event_ts_ms: int | None = None,
    ) -> LifecycleUpdateResult:
        """Enregistre l'expiration d'un ordre en conservant toute exécution partielle déjà acquise."""
        ts = _req_opt_ts(event_ts_ms, "event_ts_ms")
        prev = self._state

        if prev == OrderLifecycleState.INCONSISTENT:
            self._record_inconsistency_reason(f"mark_expired reçu sur un ordre déjà INCONSISTENT ({reason}).")
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        if prev == OrderLifecycleState.EXPIRED:
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=True,
                is_stale_event=False,
                ignored_on_terminal=True,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        if prev in (
            OrderLifecycleState.FILLED,
            OrderLifecycleState.CANCELED,
            OrderLifecycleState.REJECTED,
        ) or self._executed_contracts >= self._requested_contracts:
            self._record_inconsistency_reason(
                f"Contradiction : expiration reçue depuis l'état '{prev.value}' (executed={self._executed_contracts}/{self._requested_contracts})."
            )
            changed = self._apply_transition(
                to_state=OrderLifecycleState.INCONSISTENT,
                trigger="MARK_EXPIRED",
                reason=reason,
                event_ts_ms=ts,
            )
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        changed = self._apply_transition(
            to_state=OrderLifecycleState.EXPIRED,
            trigger="MARK_EXPIRED",
            reason=reason,
            event_ts_ms=ts,
        )
        return LifecycleUpdateResult(
            previous_state=prev,
            current_state=self._state,
            state_changed=changed,
            is_duplicate_event=False,
            is_stale_event=False,
            ignored_on_terminal=False,
            reconciliation_result=None,
            snapshot=self.snapshot(),
        )

    # --------------------------------------------------------------------------
    # Ingestion des fills et snapshots d'ordre OKX (via réconciliation B2.2.2)
    # --------------------------------------------------------------------------

    def apply_fill(
        self,
        fill: OkxFillData,
        *,
        expect_complete_fills: bool = False,
    ) -> LifecycleUpdateResult:
        """Ingère de façon idempotente un fill unique OKX."""
        return self.apply_fills([fill], expect_complete_fills=expect_complete_fills)

    def apply_fills(
        self,
        fills: Iterable[OkxFillData],
        *,
        expect_complete_fills: bool = False,
    ) -> LifecycleUpdateResult:
        """
        Ingère un lot de fills OKX (potentiellement dans le désordre, dupliqués ou tardifs après CANCELED).
        Ne provoque jamais de double comptage et n'écrase jamais une exécution antérieure.
        """
        fill_list = list(fills)
        prev = self._state
        if not fill_list:
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=True,
                is_stale_event=False,
                ignored_on_terminal=self.is_terminal,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        # 1. Validation stricte des identifiants de chaque fill avant ingestion
        side_mismatch_reasons: list[str] = []
        valid_fills: list[OkxFillData] = []
        for f in fill_list:
            if not isinstance(f, OkxFillData):
                raise OkxLifecycleError(f"OkxFillData attendu (reçu : {type(f).__name__}).")
            self._identity = self._identity.merge_identifiers(
                inst_id=f.inst_id,
                ord_id=f.ord_id,
                cl_ord_id=f.cl_ord_id or None,
            )
            if f.side.strip().lower() != self._side:
                side_mismatch_reasons.append(
                    f"Fill '{f.bill_id or f.trade_id}' a side='{f.side}' différent de '{self._side}'."
                )
            else:
                valid_fills.append(f)

        # Si un snapshot d'ordre est déjà mémorisé, déléguer directement à `apply_exchange_update`
        # afin que la réconciliation B2.2.2 complète (`order` + `aggregator`) pilote l'état.
        if self._last_order_data is not None and not side_mismatch_reasons:
            return self._reconcile_with_stored_order(
                new_fills=valid_fills,
                expect_complete_fills=expect_complete_fills,
            )

        # Sinon (aucun `OkxOrderData` reçu jusqu'ici, ou anomalie de `side`) :
        ingest_results = self._aggregator.ingest_fills(valid_fills, self._instrument)
        all_duplicates = bool(ingest_results) and all(r.is_duplicate for r in ingest_results)

        ord_id_for_summary = self._identity.ord_id
        summary = self._aggregator.summarize_order(
            ord_id=ord_id_for_summary,
            instrument=self._instrument,
            cl_ord_id=self._identity.cl_ord_id,
        )
        self._sync_from_fills_summary(summary)

        rec_result = reconcile_order_and_fills(
            None,
            [],
            self._instrument,
            aggregator=self._aggregator,
            expect_complete_fills=expect_complete_fills,
        ) if False else OrderReconciliationResult(
            status=(
                ReconciliationStatus.INCONSISTENT
                if side_mismatch_reasons
                else ReconciliationStatus.PENDING_DATA
            ),
            inst_id=self._instrument.inst_id,
            ord_id=ord_id_for_summary,
            normalized_order=None,
            fills_summary=summary,
            order_executed_contracts=None,
            fills_executed_contracts=summary.executed_contracts,
            order_executed_qty=None,
            fills_executed_qty=summary.executed_qty,
            discrepancy_contracts=None,
            discrepancy_base_qty=None,
            missing_contracts=Decimal("0"),
            missing_base_qty=Decimal("0"),
            missing_data=("order_snapshot",),
            issues=tuple(side_mismatch_reasons),
            duplicate_fill_uids=tuple(r.fill_uid for r in ingest_results if r.is_duplicate),
        )

        self._last_reconciliation_status = rec_result.status
        self._missing_data = rec_result.missing_data
        event_ts = summary.last_fill_ts_ms

        if side_mismatch_reasons:
            for r_msg in side_mismatch_reasons:
                self._record_inconsistency_reason(r_msg)
            changed = self._apply_transition(
                to_state=OrderLifecycleState.INCONSISTENT,
                trigger="APPLY_FILLS",
                reason=side_mismatch_reasons[0],
                event_ts_ms=event_ts,
            )
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=rec_result,
                snapshot=self.snapshot(),
            )

        if prev == OrderLifecycleState.INCONSISTENT:
            self._reconciliation_version += 1
            self._update_Accounting_buckets_for_state(OrderLifecycleState.INCONSISTENT)
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=all_duplicates,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=rec_result,
                snapshot=self.snapshot(),
            )

        if all_duplicates:
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=True,
                is_stale_event=False,
                ignored_on_terminal=self.is_terminal,
                reconciliation_result=rec_result,
                snapshot=self.snapshot(),
            )

        if self._executed_contracts > self._requested_contracts:
            self._record_inconsistency_reason(
                f"Somme des fills ({self._executed_contracts}) supérieure à requested_contracts ({self._requested_contracts})."
            )
            changed = self._apply_transition(
                to_state=OrderLifecycleState.INCONSISTENT,
                trigger="APPLY_FILLS",
                reason="Dépassement de la quantité demandée",
                event_ts_ms=event_ts,
            )
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=rec_result,
                snapshot=self.snapshot(),
            )

        # Réception d'un nouveau fill alors que l'ordre était déjà terminal sans OkxOrderData (ex. mark_rejected / mark_expired)
        if prev in (OrderLifecycleState.REJECTED, OrderLifecycleState.CANCELED, OrderLifecycleState.EXPIRED):
            self._record_inconsistency_reason(
                f"Fill tardif ({self._executed_contracts} contrat(s)) reçu après passage à '{prev.value}' sans snapshot d'ordre concordant."
            )
            changed = self._apply_transition(
                to_state=OrderLifecycleState.INCONSISTENT,
                trigger="LATE_FILL_AFTER_TERMINAL",
                reason=f"Fill reçu après {prev.value}",
                event_ts_ms=event_ts,
            )
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=rec_result,
                snapshot=self.snapshot(),
            )

        # État actif sans snapshot d'ordre confirmant 'filled' :
        # Tant que le snapshot d'ordre OKX ne confirme pas `state='filled'`, un ordre avec fills reste
        # `CANCEL_PENDING` (si annulation en cours) ou `PARTIALLY_FILLED` (en attente de confirmation d'ordre).
        target = (
            OrderLifecycleState.CANCEL_PENDING
            if prev == OrderLifecycleState.CANCEL_PENDING
            else OrderLifecycleState.PARTIALLY_FILLED
        )
        changed = self._apply_transition(
            to_state=target,
            trigger="APPLY_FILLS",
            reason="Exécution(s) enregistrée(s) en attente de snapshot d'ordre",
            event_ts_ms=event_ts,
        )
        if not changed:
            self._update_Accounting_buckets_for_state(self._state)
        return LifecycleUpdateResult(
            previous_state=prev,
            current_state=self._state,
            state_changed=changed,
            is_duplicate_event=False,
            is_stale_event=False,
            ignored_on_terminal=False,
            reconciliation_result=rec_result,
            snapshot=self.snapshot(),
        )

    def _reconcile_with_stored_order(
        self,
        *,
        new_fills: list[OkxFillData],
        expect_complete_fills: bool,
    ) -> LifecycleUpdateResult:
        assert self._last_order_data is not None
        prev = self._state
        ingest_results = self._aggregator.ingest_fills(new_fills, self._instrument)
        all_duplicates = bool(ingest_results) and all(r.is_duplicate for r in ingest_results)

        return self._evaluate_order_and_aggregator(
            order=self._last_order_data,
            prev_state=prev,
            expect_complete_fills=expect_complete_fills,
            batch_had_only_duplicate_fills=all_duplicates,
            batch_duplicate_uids=tuple(r.fill_uid for r in ingest_results if r.is_duplicate),
            is_fill_triggered=True,
        )

    def apply_order_snapshot(
        self,
        order: OkxOrderData,
        *,
        expect_complete_fills: bool = False,
    ) -> LifecycleUpdateResult:
        """
        Applique un snapshot `OkxOrderData` et le réconcilie contre les fills déjà connus.
        Par défaut (`expect_complete_fills=False`), si les fills d'un ordre rempli/partiel ne sont
        pas encore arrivés, la réconciliation signale `PENDING_DATA` sans basculer prématurément en `FILLED`.
        """
        return self.apply_exchange_update(
            order=order,
            fills=None,
            expect_complete_fills=expect_complete_fills,
        )

    def apply_exchange_update(
        self,
        *,
        order: OkxOrderData,
        fills: Iterable[OkxFillData] | None = None,
        expect_complete_fills: bool = True,
    ) -> LifecycleUpdateResult:
        """
        Applique conjointement un snapshot `OkxOrderData` et une collection optionnelle de `OkxFillData`,
        en s'appuyant sur `reconcile_order_and_fills` (B2.2.2).
        """
        if not isinstance(order, OkxOrderData):
            raise OkxLifecycleError(f"OkxOrderData attendu (reçu : {type(order).__name__}).")

        prev = self._state

        # 1. Validation et fusion stricte de l'identité de l'ordre
        self._identity = self._identity.merge_identifiers(
            inst_id=order.inst_id,
            ord_id=order.ord_id,
            cl_ord_id=order.cl_ord_id or None,
        )

        # 2. Détection de contradictions structurelles sur l'ordre lui-même (`side`, `sz`)
        structural_issues: list[str] = []
        if order.side.strip().lower() != self._side:
            structural_issues.append(
                f"Contradiction de sens ('side') : order.side='{order.side}' vs existant='{self._side}'."
            )
        order_sz = _req_pos_dec(order.sz, "order.sz")
        if _norm_dec(order_sz) != self._requested_contracts:
            structural_issues.append(
                f"Contradiction de quantité demandée ('sz') : order.sz={order_sz} vs "
                f"requested_contracts={self._requested_contracts}."
            )

        fill_list: list[OkxFillData] | None = list(fills) if fills is not None else None
        batch_dup_uids: list[str] = []
        all_fills_dup = True

        if fill_list is not None:
            for f in fill_list:
                if not isinstance(f, OkxFillData):
                    raise OkxLifecycleError(f"OkxFillData attendu dans 'fills' (reçu : {type(f).__name__}).")
                if f.inst_id.strip().upper() != self._identity.inst_id or f.ord_id.strip() != self._identity.ord_id:
                    structural_issues.append(
                        f"Fill '{f.bill_id or f.trade_id}' ne correspond pas à ({self._identity.inst_id}, {self._identity.ord_id})."
                    )
                    continue
                if f.cl_ord_id.strip() and self._identity.cl_ord_id and f.cl_ord_id.strip() != self._identity.cl_ord_id:
                    raise OkxOrderIdentityConflictError(
                        f"Conflit de cl_ord_id sur le fill '{f.bill_id or f.trade_id}' : "
                        f"'{f.cl_ord_id}' vs '{self._identity.cl_ord_id}'."
                    )
                if f.side.strip().lower() != self._side:
                    structural_issues.append(
                        f"Fill '{f.bill_id or f.trade_id}' a side='{f.side}' différent de '{self._side}'."
                    )
                    continue
                res = self._aggregator.ingest_fill(f, self._instrument)
                if res.is_duplicate:
                    batch_dup_uids.append(res.fill_uid)
                else:
                    all_fills_dup = False

        if structural_issues:
            summary = self._aggregator.summarize_order(
                ord_id=self._identity.ord_id,
                instrument=self._instrument,
                cl_ord_id=self._identity.cl_ord_id,
            )
            self._sync_from_fills_summary(summary)
            for msg in structural_issues:
                self._record_inconsistency_reason(msg)
            self._last_reconciliation_status = ReconciliationStatus.INCONSISTENT
            changed = self._apply_transition(
                to_state=OrderLifecycleState.INCONSISTENT,
                trigger="EXCHANGE_UPDATE_CONFLICT",
                reason=structural_issues[0],
                event_ts_ms=order.u_time_ms,
            )
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        # 3. Détection d'événement d'ordre strictement dupliqué
        order_sig = (
            order.state.strip().lower(),
            _norm_dec(order_sz),
            _norm_dec(order.acc_fill_sz) if order.acc_fill_sz is not None else None,
            _norm_dec(order.avg_px) if order.avg_px is not None else None,
            order.u_time_ms,
            order.cancel_source.strip().lower(),
            order.cancel_source_reason.strip().lower(),
        )
        no_new_fills = fill_list is None or len(fill_list) == 0 or all_fills_dup
        if self._last_order_signature == order_sig and no_new_fills:
            summary = self._aggregator.summarize_order(
                ord_id=self._identity.ord_id,
                instrument=self._instrument,
                cl_ord_id=self._identity.cl_ord_id,
            )
            self._sync_from_fills_summary(summary)
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=True,
                is_stale_event=False,
                ignored_on_terminal=self.is_terminal,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        # 4. Gestion des snapshots reçus dans le désordre (plus anciens que l'état déjà connu)
        if self._is_harmless_stale_order_snapshot(order) and no_new_fills:
            summary = self._aggregator.summarize_order(
                ord_id=self._identity.ord_id,
                instrument=self._instrument,
                cl_ord_id=self._identity.cl_ord_id,
            )
            self._sync_from_fills_summary(summary)
            return LifecycleUpdateResult(
                previous_state=prev,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=False,
                is_stale_event=True,
                ignored_on_terminal=self.is_terminal,
                reconciliation_result=None,
                snapshot=self.snapshot(),
            )

        return self._evaluate_order_and_aggregator(
            order=order,
            prev_state=prev,
            expect_complete_fills=expect_complete_fills,
            batch_had_only_duplicate_fills=(bool(batch_dup_uids) and all_fills_dup),
            batch_duplicate_uids=tuple(batch_dup_uids),
            is_fill_triggered=False,
            order_sig=order_sig,
        )

    def _is_harmless_stale_order_snapshot(self, order: OkxOrderData) -> bool:
        """
        Détermine si `order` est un snapshot non-terminal antérieur arrivé dans le désordre
        (ex. `state='live'` avec `uTime=1000` reçu après `PARTIALLY_FILLED` ou `FILLED` à `t=2000`).
        Un snapshot annonçant un état terminal contradictoire (`canceled`/`rejected`/`expired` vs `FILLED`)
        n'est JAMAIS considéré comme inoffensif.
        """
        raw_st = order.state.strip().lower()
        if raw_st not in ("live", "partially_filled"):
            return False

        order_acc = order.acc_fill_sz if order.acc_fill_sz is not None else Decimal("0")
        if order_acc > self._executed_contracts:
            return False

        # Cas A : horodatage d'ordre strictement antérieur au dernier snapshot d'ordre connu
        if (
            order.u_time_ms is not None
            and self._last_order_u_time_ms is not None
            and order.u_time_ms < self._last_order_u_time_ms
        ):
            return True

        # Cas B : fills déjà reçus à un timestamp plus récent que ce snapshot d'ordre
        if (
            order.u_time_ms is not None
            and self._last_fill_at_ms is not None
            and order.u_time_ms < self._last_fill_at_ms
            and order_acc < self._executed_contracts
        ):
            return True

        return False

    def _evaluate_order_and_aggregator(
        self,
        *,
        order: OkxOrderData,
        prev_state: OrderLifecycleState,
        expect_complete_fills: bool,
        batch_had_only_duplicate_fills: bool,
        batch_duplicate_uids: tuple[str, ...],
        is_fill_triggered: bool,
        order_sig: tuple[Any, ...] | None = None,
    ) -> LifecycleUpdateResult:
        is_expiration = _is_okx_order_expiration(order)
        # Pour `reconcile_order_and_fills` (B2.2.2), adapter `state='expired'` en `'canceled'`
        # afin de réutiliser la validation exacte des quantités, prix moyens et frais.
        order_for_rec = (
            replace(order, state="canceled")
            if order.state.strip().lower() == "expired"
            else order
        )

        # Passer `fills=None` lorsque aucun lot complet n'est exigé et qu'aucun fill n'a encore été reçu
        fills_arg: list[OkxFillData] | None = (
            None
            if (not expect_complete_fills and len(self._aggregator.processed_fill_uids) == 0)
            else []
        )

        rec = reconcile_order_and_fills(
            order_for_rec,
            fills_arg,
            self._instrument,
            aggregator=self._aggregator,
            expect_complete_fills=expect_complete_fills,
            reference_price=self._requested_price,
        )
        if batch_duplicate_uids and rec.status == ReconciliationStatus.RECONCILED:
            rec = replace(
                rec,
                status=ReconciliationStatus.DUPLICATE_FILL,
                duplicate_fill_uids=batch_duplicate_uids,
            )

        self._sync_from_fills_summary(rec.fills_summary)
        self._last_reconciliation_status = rec.status
        self._missing_data = rec.missing_data

        # Mettre à jour les métadonnées d'ordre (sans jamais écraser à la baisse `self._executed_contracts`)
        if order.pos_side.strip():
            self._pos_side = order.pos_side.strip().lower()
        if order.td_mode.strip():
            self._td_mode = order.td_mode.strip().lower()
        if order.px is not None and self._requested_price is None:
            self._requested_price = _norm_dec(order.px)
            self._requested_base_qty = self._compute_requested_base_qty(
                self._requested_contracts, self._requested_price
            )
        if order.c_time_ms is not None and self._created_at_ms is None:
            self._created_at_ms = order.c_time_ms

        event_ts = order.u_time_ms if not is_fill_triggered else (rec.fills_summary.last_fill_ts_ms or order.u_time_ms)
        if order.u_time_ms is not None:
            if self._last_order_u_time_ms is None or order.u_time_ms >= self._last_order_u_time_ms:
                self._last_order_u_time_ms = order.u_time_ms
                self._last_order_data = order
                if order_sig is not None:
                    self._last_order_signature = order_sig
        elif self._last_order_data is None:
            self._last_order_data = order
            if order_sig is not None:
                self._last_order_signature = order_sig

        # Règle absolue #23 : aucun retour silencieux d'INCONSISTENT vers FILLED ou un autre état
        if prev_state == OrderLifecycleState.INCONSISTENT:
            for issue in rec.issues:
                self._record_inconsistency_reason(issue)
            self._reconciliation_version += 1
            self._update_Accounting_buckets_for_state(OrderLifecycleState.INCONSISTENT)
            return LifecycleUpdateResult(
                previous_state=prev_state,
                current_state=self._state,
                state_changed=False,
                is_duplicate_event=batch_had_only_duplicate_fills,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=rec,
                snapshot=self.snapshot(),
            )

        # Vérifier qu'une réponse REST ne contredit pas à la baisse une exécution déjà comptabilisée
        # (sauf si le snapshot mémorisé est simplement antérieur au nouveau fill reçu sur un ordre actif :
        # dans ce cas B2.2.2 remonte `PENDING_DATA` avec `'updated_order_snapshot'`).
        awaiting_newer_order_snapshot = (
            rec.status == ReconciliationStatus.PENDING_DATA
            and "updated_order_snapshot" in rec.missing_data
        )
        order_acc = rec.order_executed_contracts
        if (
            not awaiting_newer_order_snapshot
            and order_acc is not None
            and order_acc < self._executed_contracts
        ):
            msg = (
                f"Contradiction REST : order.accFillSz={order_acc} inférieur aux contrats déjà comptabilisés "
                f"({self._executed_contracts})."
            )
            self._record_inconsistency_reason(msg)
            changed = self._apply_transition(
                to_state=OrderLifecycleState.INCONSISTENT,
                trigger="REST_CONTRADICTION",
                reason=msg,
                event_ts_ms=event_ts,
            )
            return LifecycleUpdateResult(
                previous_state=prev_state,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=rec,
                snapshot=self.snapshot(),
            )

        if awaiting_newer_order_snapshot:
            target_waiting = (
                OrderLifecycleState.CANCEL_PENDING
                if prev_state == OrderLifecycleState.CANCEL_PENDING
                else OrderLifecycleState.PARTIALLY_FILLED
            )
            changed = self._apply_transition(
                to_state=target_waiting,
                trigger="RECONCILE_FILLS",
                reason="Nouveau(x) fill(s) comptabilisé(s) en attente d'un snapshot d'ordre plus récent",
                event_ts_ms=event_ts,
            )
            if not changed:
                self._update_Accounting_buckets_for_state(self._state)
            return LifecycleUpdateResult(
                previous_state=prev_state,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=rec,
                snapshot=self.snapshot(),
            )

        # Si `order.accFillSz` est supérieur aux fills reçus (mode PENDING_DATA) et > `_executed_contracts`,
        # mettre à jour `_executed_contracts` depuis `normalized_order` (y compris lorsqu'un premier fill
        # partiel a déjà été reçu et qu'un fill additionnel manque encore), sans perdre les fills connus.
        if (
            rec.status == ReconciliationStatus.PENDING_DATA
            and rec.normalized_order is not None
            and rec.normalized_order.executed_contracts > self._executed_contracts
        ):
            self._executed_contracts = rec.normalized_order.executed_contracts
            self._executed_base_quantity = rec.normalized_order.executed_qty
            if rec.normalized_order.average_fill_price is not None:
                self._average_fill_price = rec.normalized_order.average_fill_price
            if rec.fills_summary.fill_count == 0:
                self._fees_by_ccy = dict(rec.normalized_order.fees_by_ccy)
                self._rebates_by_ccy = dict(rec.normalized_order.rebates_by_ccy)
                self._gross_pnl = rec.normalized_order.gross_pnl
                self._net_pnl = rec.normalized_order.net_pnl

        # Cas d'incohérence détectée par B2.2.2
        if rec.status == ReconciliationStatus.INCONSISTENT or rec.normalized_order is None:
            for issue in rec.issues:
                self._record_inconsistency_reason(issue)
            if not rec.issues and rec.normalized_order is None:
                msg = f"Données d'ordre incomplètes ({', '.join(rec.missing_data)})."
                if rec.status == ReconciliationStatus.PENDING_DATA:
                    # `order.acc_fill_sz` absent -> rester en UNKNOWN / état courant sans confirmer FILLED
                    target_pending = (
                        OrderLifecycleState.UNKNOWN
                        if prev_state == OrderLifecycleState.CREATED
                        else prev_state
                    )
                    changed = self._apply_transition(
                        to_state=target_pending,
                        trigger="PENDING_ORDER_FIELDS",
                        reason=msg,
                        event_ts_ms=event_ts,
                    )
                    return LifecycleUpdateResult(
                        previous_state=prev_state,
                        current_state=self._state,
                        state_changed=changed,
                        is_duplicate_event=False,
                        is_stale_event=False,
                        ignored_on_terminal=self.is_terminal,
                        reconciliation_result=rec,
                        snapshot=self.snapshot(),
                    )
                self._record_inconsistency_reason(msg)

            changed = self._apply_transition(
                to_state=OrderLifecycleState.INCONSISTENT,
                trigger="RECONCILIATION_INCONSISTENT",
                reason=rec.issues[0] if rec.issues else "Incohérence de réconciliation",
                event_ts_ms=event_ts,
            )
            return LifecycleUpdateResult(
                previous_state=prev_state,
                current_state=self._state,
                state_changed=changed,
                is_duplicate_event=False,
                is_stale_event=False,
                ignored_on_terminal=False,
                reconciliation_result=rec,
                snapshot=self.snapshot(),
            )

        norm_ord = rec.normalized_order

        # Déterminer l'état cible du cycle de vie à partir de `norm_ord.state` et de `rec.status`
        if norm_ord.state == NormalizedOrderState.PENDING:
            target_state = (
                OrderLifecycleState.CANCEL_PENDING
                if prev_state == OrderLifecycleState.CANCEL_PENDING
                else OrderLifecycleState.PENDING
            )
        elif norm_ord.state == NormalizedOrderState.PARTIALLY_FILLED:
            target_state = (
                OrderLifecycleState.CANCEL_PENDING
                if prev_state == OrderLifecycleState.CANCEL_PENDING
                else OrderLifecycleState.PARTIALLY_FILLED
            )
        elif norm_ord.state == NormalizedOrderState.FILLED:
            # Règle B2.2.3 Section 6 : confirmation `FILLED` uniquement lorsque la réconciliation B2.2.2
            # confirme les fills (`RECONCILED` ou `DUPLICATE_FILL` avec `fill_count > 0`).
            if rec.status in (ReconciliationStatus.RECONCILED, ReconciliationStatus.DUPLICATE_FILL) and rec.fills_summary.fill_count > 0:
                target_state = OrderLifecycleState.FILLED
            else:
                # Les fills manquent encore (`PENDING_DATA`) : ne pas marquer FILLED prématurément !
                target_state = (
                    OrderLifecycleState.CANCEL_PENDING
                    if prev_state == OrderLifecycleState.CANCEL_PENDING
                    else OrderLifecycleState.PARTIALLY_FILLED
                )
        elif norm_ord.state == NormalizedOrderState.CANCELED:
            target_state = OrderLifecycleState.EXPIRED if is_expiration else OrderLifecycleState.CANCELED
        elif norm_ord.state == NormalizedOrderState.REJECTED:
            target_state = OrderLifecycleState.REJECTED
        else:
            raise OkxLifecycleError(f"NormalizedOrderState non supporté : {norm_ord.state!r}")

        changed = self._apply_transition(
            to_state=target_state,
            trigger="RECONCILE_FILLS" if is_fill_triggered else "RECONCILE_ORDER",
            reason=f"Réconciliation OKX ({rec.status.value}, okx_state={order.state})",
            event_ts_ms=event_ts,
        )
        if not changed:
            self._update_Accounting_buckets_for_state(self._state)

        return LifecycleUpdateResult(
            previous_state=prev_state,
            current_state=self._state,
            state_changed=changed,
            is_duplicate_event=(batch_had_only_duplicate_fills and not changed),
            is_stale_event=False,
            ignored_on_terminal=(prev_state in TERMINAL_LIFECYCLE_STATES and not changed),
            reconciliation_result=rec,
            snapshot=self.snapshot(),
        )

    # --------------------------------------------------------------------------
    # Export / Restauration de checkpoint mémoire (zéro float)
    # --------------------------------------------------------------------------

    def export_checkpoint(self) -> dict[str, Any]:
        """
        Sérialise l'intégralité du cycle de vie de l'ordre en structures primitives sans `float`.
        NOTE : Ce checkpoint mémoire doit être persisté dans une base transactionnelle (future étape)
        pour survivre à un redémarrage du processus Python.
        """
        return {
            "version": self.CHECKPOINT_VERSION,
            "identity": self._identity.to_checkpoint_dict(),
            "inst_id": self._instrument.inst_id,
            "side": self._side,
            "pos_side": self._pos_side,
            "td_mode": self._td_mode,
            "ord_type": self._ord_type,
            "state": self._state.value,
            "quantities": {
                "requested_contracts": str(self._requested_contracts),
                "executed_contracts": str(self._executed_contracts),
                "remaining_active_contracts": str(self._remaining_active_contracts),
                "canceled_unfilled_contracts": str(self._canceled_unfilled_contracts),
                "requested_base_qty": (
                    str(self._requested_base_qty) if self._requested_base_qty is not None else None
                ),
                "executed_base_quantity": str(self._executed_base_quantity),
                "average_fill_price": (
                    str(self._average_fill_price) if self._average_fill_price is not None else None
                ),
                "requested_price": (
                    str(self._requested_price) if self._requested_price is not None else None
                ),
                "fees_by_ccy": {k: str(v) for k, v in sorted(self._fees_by_ccy.items())},
                "rebates_by_ccy": {k: str(v) for k, v in sorted(self._rebates_by_ccy.items())},
                "gross_pnl": str(self._gross_pnl) if self._gross_pnl is not None else None,
                "net_pnl": str(self._net_pnl) if self._net_pnl is not None else None,
            },
            "fill_uids": list(self._known_fill_uids),
            "duplicate_fill_count": self._duplicate_fill_count,
            "aggregator_checkpoint": self._aggregator.export_checkpoint(),
            "last_order_raw": dict(self._last_order_data.raw) if self._last_order_data is not None else None,
            "reconciliation_version": self._reconciliation_version,
            "last_reconciliation_status": (
                self._last_reconciliation_status.value
                if self._last_reconciliation_status is not None
                else None
            ),
            "missing_data": list(self._missing_data),
            "inconsistency_reasons": list(self._inconsistency_reasons),
            "timestamps": {
                "created_at_ms": self._created_at_ms,
                "first_fill_at_ms": self._first_fill_at_ms,
                "last_fill_at_ms": self._last_fill_at_ms,
                "last_order_u_time_ms": self._last_order_u_time_ms,
                "terminal_at_ms": self._terminal_at_ms,
                "updated_at_ms": self._updated_at_ms,
            },
            "transition_history": [t.to_checkpoint_dict() for t in self._transitions],
        }

    @classmethod
    def from_checkpoint(
        cls,
        checkpoint: Mapping[str, Any],
        *,
        instrument: OkxSwapInstrument,
        shared_aggregator: OkxOrderFillAggregator | None = None,
    ) -> OkxOrderStateMachine:
        """Restaure exactement une instance `OkxOrderStateMachine` depuis un checkpoint."""
        if not isinstance(checkpoint, Mapping):
            raise OkxLifecycleError("Checkpoint OkxOrderStateMachine invalide.")
        if checkpoint.get("version") != cls.CHECKPOINT_VERSION:
            raise OkxLifecycleError(
                f"Version de checkpoint non supportée : {checkpoint.get('version')!r}."
            )

        identity = OrderIdentity.from_checkpoint_dict(checkpoint["identity"])
        qty = checkpoint.get("quantities")
        if not isinstance(qty, Mapping):
            raise OkxLifecycleError("Section 'quantities' absente ou invalide dans le checkpoint.")

        agg_ckpt = checkpoint.get("aggregator_checkpoint")
        if not isinstance(agg_ckpt, Mapping):
            raise OkxLifecycleError("Section 'aggregator_checkpoint' absente du checkpoint.")

        if shared_aggregator is not None:
            shared_aggregator.restore_checkpoint(agg_ckpt)
            agg = shared_aggregator
        else:
            agg = OkxOrderFillAggregator.from_checkpoint(agg_ckpt)

        restored_state = OrderLifecycleState(str(checkpoint["state"]))
        ts_map = checkpoint.get("timestamps", {})
        if not isinstance(ts_map, Mapping):
            raise OkxLifecycleError("Section 'timestamps' invalide dans le checkpoint.")

        machine = cls(
            identity=identity,
            instrument=instrument,
            side=str(checkpoint["side"]),
            requested_contracts=_req_pos_dec(qty.get("requested_contracts"), "ckpt.requested_contracts"),
            ord_type=str(checkpoint.get("ord_type", "limit")),
            td_mode=str(checkpoint.get("td_mode", "isolated")),
            pos_side=str(checkpoint.get("pos_side", "")),
            requested_price=_req_opt_dec(qty.get("requested_price"), "ckpt.requested_price"),
            initial_state=restored_state,
            created_at_ms=_req_opt_ts(ts_map.get("created_at_ms"), "ckpt.created_at_ms"),
            aggregator=agg,
            _skip_initial_transition=True,
        )

        machine._executed_contracts = _norm_dec(_req_dec(qty.get("executed_contracts"), "ckpt.executed_contracts"))
        machine._remaining_active_contracts = _norm_dec(
            _req_dec(qty.get("remaining_active_contracts"), "ckpt.remaining_active_contracts")
        )
        machine._canceled_unfilled_contracts = _norm_dec(
            _req_dec(qty.get("canceled_unfilled_contracts"), "ckpt.canceled_unfilled_contracts")
        )
        machine._requested_base_qty = _req_opt_dec(qty.get("requested_base_qty"), "ckpt.requested_base_qty")
        machine._executed_base_quantity = _norm_dec(
            _req_dec(qty.get("executed_base_quantity"), "ckpt.executed_base_quantity")
        )
        machine._average_fill_price = _req_opt_dec(qty.get("average_fill_price"), "ckpt.average_fill_price")

        raw_fees = qty.get("fees_by_ccy", {})
        raw_rebates = qty.get("rebates_by_ccy", {})
        if not isinstance(raw_fees, Mapping) or not isinstance(raw_rebates, Mapping):
            raise OkxLifecycleError("fees_by_ccy / rebates_by_ccy invalides dans le checkpoint.")
        machine._fees_by_ccy = {
            str(k).upper(): _norm_dec(_req_dec(v, f"ckpt.fees[{k}]")) for k, v in raw_fees.items()
        }
        machine._rebates_by_ccy = {
            str(k).upper(): _norm_dec(_req_dec(v, f"ckpt.rebates[{k}]")) for k, v in raw_rebates.items()
        }
        machine._gross_pnl = _req_opt_dec(qty.get("gross_pnl"), "ckpt.gross_pnl")
        machine._net_pnl = _req_opt_dec(qty.get("net_pnl"), "ckpt.net_pnl")

        machine._known_fill_uids = [str(u) for u in checkpoint.get("fill_uids", [])]
        machine._duplicate_fill_count = int(checkpoint.get("duplicate_fill_count", 0))

        last_raw = checkpoint.get("last_order_raw")
        if isinstance(last_raw, Mapping):
            last_order = OkxOrderData.from_okx_dict(last_raw)
            machine._last_order_data = last_order
            machine._last_order_signature = (
                last_order.state.strip().lower(),
                _norm_dec(last_order.sz),
                _norm_dec(last_order.acc_fill_sz) if last_order.acc_fill_sz is not None else None,
                _norm_dec(last_order.avg_px) if last_order.avg_px is not None else None,
                last_order.u_time_ms,
                last_order.cancel_source.strip().lower(),
                last_order.cancel_source_reason.strip().lower(),
            )

        machine._reconciliation_version = int(checkpoint["reconciliation_version"])
        raw_rec_st = checkpoint.get("last_reconciliation_status")
        machine._last_reconciliation_status = (
            ReconciliationStatus(str(raw_rec_st)) if raw_rec_st is not None else None
        )
        machine._missing_data = tuple(str(x) for x in checkpoint.get("missing_data", ()))
        machine._inconsistency_reasons = [str(r) for r in checkpoint.get("inconsistency_reasons", ())]

        machine._first_fill_at_ms = _req_opt_ts(ts_map.get("first_fill_at_ms"), "ckpt.first_fill_at_ms")
        machine._last_fill_at_ms = _req_opt_ts(ts_map.get("last_fill_at_ms"), "ckpt.last_fill_at_ms")
        machine._last_order_u_time_ms = _req_opt_ts(ts_map.get("last_order_u_time_ms"), "ckpt.last_order_u_time_ms")
        machine._terminal_at_ms = _req_opt_ts(ts_map.get("terminal_at_ms"), "ckpt.terminal_at_ms")
        machine._updated_at_ms = _req_opt_ts(ts_map.get("updated_at_ms"), "ckpt.updated_at_ms")

        raw_hist = checkpoint.get("transition_history", [])
        if not isinstance(raw_hist, list):
            raise OkxLifecycleError("transition_history invalide dans le checkpoint.")
        machine._transitions = [OrderStateTransition.from_checkpoint_dict(item) for item in raw_hist]

        return machine


# ==============================================================================
# Registre multi-ordres avec déduplication d'identité et d'exécutions
# ==============================================================================


class OkxOrderLifecycleRegistry:
    """
    Registre en mémoire sans doublon d'ordres OKX Demo, indexé à la fois par `ord_id`
    et par `cl_ord_id` sous `(exchange, trading_mode, inst_id)`.

    Garantit :
    - Aucun doublon d'ordre lorsque `ord_id` est assigné après coup à un ordre créé via `cl_ord_id`.
    - Détection immédiate d'une collision contradictoire entre deux ordres distincts (`OkxOrderIdentityConflictError`).
    - Partage d'un `OkxOrderFillAggregator` unique garantissant zéro double comptage de fill.
    """

    CHECKPOINT_VERSION = 1

    def __init__(self) -> None:
        self._aggregator = OkxOrderFillAggregator()
        self._machines_by_uid: dict[str, OkxOrderStateMachine] = {}
        self._uid_by_ord_key: dict[tuple[str, str, str, str], str] = {}
        self._uid_by_cl_key: dict[tuple[str, str, str, str], str] = {}

    @property
    def order_count(self) -> int:
        return len(self._machines_by_uid)

    def _sync_identity_indexes(self, machine: OkxOrderStateMachine) -> None:
        ident = machine.identity
        uid = ident.internal_uid
        if ident.ord_id:
            okey = (ident.exchange, ident.trading_mode, ident.inst_id, ident.ord_id)
            existing_uid = self._uid_by_ord_key.get(okey)
            if existing_uid is not None and existing_uid != uid:
                raise OkxOrderIdentityConflictError(
                    f"Collision d'ord_id='{ident.ord_id}' entre deux ordres distincts : "
                    f"'{existing_uid}' et '{uid}'."
                )
            self._uid_by_ord_key[okey] = uid

        if ident.cl_ord_id:
            ckey = (ident.exchange, ident.trading_mode, ident.inst_id, ident.cl_ord_id)
            existing_uid = self._uid_by_cl_key.get(ckey)
            if existing_uid is not None and existing_uid != uid:
                raise OkxOrderIdentityConflictError(
                    f"Collision de cl_ord_id='{ident.cl_ord_id}' entre deux ordres distincts : "
                    f"'{existing_uid}' et '{uid}'."
                )
            self._uid_by_cl_key[ckey] = uid

    def find_machine(
        self,
        *,
        inst_id: str,
        ord_id: str = "",
        cl_ord_id: str = "",
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
    ) -> OkxOrderStateMachine | None:
        """Recherche un ordre existant par `ord_id` et/ou `cl_ord_id`, en vérifiant l'absence de conflit."""
        ex = _validate_exchange(exchange)
        mode = _validate_trading_mode(trading_mode)
        inst = inst_id.strip().upper()
        oid = ord_id.strip()
        cid = cl_ord_id.strip()
        if not oid and not cid:
            raise OkxOrderIdentityError("Au moins 'ord_id' ou 'cl_ord_id' est requis pour rechercher un ordre.")

        uid_from_ord = self._uid_by_ord_key.get((ex, mode, inst, oid)) if oid else None
        uid_from_cl = self._uid_by_cl_key.get((ex, mode, inst, cid)) if cid else None

        if uid_from_ord is not None and uid_from_cl is not None and uid_from_ord != uid_from_cl:
            raise OkxOrderIdentityConflictError(
                f"Contradiction entre deux identités enregistrées sur '{inst}' : "
                f"ord_id='{oid}' appartient à '{uid_from_ord}' tandis que "
                f"cl_ord_id='{cid}' appartient à '{uid_from_cl}'."
            )

        target_uid = uid_from_ord or uid_from_cl
        if target_uid is None:
            return None
        return self._machines_by_uid[target_uid]

    def register_order(
        self,
        *,
        instrument: OkxSwapInstrument,
        side: str,
        requested_contracts: Decimal | str | int,
        cl_ord_id: str = "",
        ord_id: str = "",
        trading_mode: str | TradingEnvironment = "demo",
        exchange: str = "OKX",
        ord_type: str = "limit",
        td_mode: str = "isolated",
        pos_side: str = "",
        requested_price: Decimal | str | int | None = None,
        created_at_ms: int | None = None,
    ) -> OkxOrderStateMachine:
        """
        Enregistre un ordre de façon idempotente. Si l'ordre existe déjà avec les mêmes paramètres,
        enrichit éventuellement son identifiant manquant et retourne l'instance existante sans créer de doublon.
        """
        existing = self.find_machine(
            inst_id=instrument.inst_id,
            ord_id=ord_id,
            cl_ord_id=cl_ord_id,
            trading_mode=trading_mode,
            exchange=exchange,
        )
        req_dec = _norm_dec(_req_pos_dec(requested_contracts, "requested_contracts"))
        clean_side = side.strip().lower()

        if existing is not None:
            snap = existing.snapshot()
            if snap.side != clean_side or snap.requested_contracts != req_dec:
                raise OkxOrderIdentityConflictError(
                    f"Tentative de ré-enregistrement contradictoire pour l'ordre '{existing.identity.internal_uid}' : "
                    f"(side={clean_side}, sz={req_dec}) vs existant (side={snap.side}, sz={snap.requested_contracts})."
                )
            existing._identity = existing._identity.merge_identifiers(
                inst_id=instrument.inst_id,
                ord_id=ord_id or None,
                cl_ord_id=cl_ord_id or None,
            )
            self._sync_identity_indexes(existing)
            return existing

        machine = OkxOrderStateMachine.create(
            instrument=instrument,
            side=side,
            requested_contracts=requested_contracts,
            cl_ord_id=cl_ord_id,
            ord_id=ord_id,
            trading_mode=trading_mode,
            exchange=exchange,
            ord_type=ord_type,
            td_mode=td_mode,
            pos_side=pos_side,
            requested_price=requested_price,
            created_at_ms=created_at_ms,
            aggregator=self._aggregator,
        )
        self._machines_by_uid[machine.identity.internal_uid] = machine
        self._sync_identity_indexes(machine)
        return machine

    def ingest_order_snapshot(
        self,
        order: OkxOrderData,
        instrument: OkxSwapInstrument,
        *,
        fills: Iterable[OkxFillData] | None = None,
        expect_complete_fills: bool = False,
        trading_mode: str | TradingEnvironment = "demo",
    ) -> LifecycleUpdateResult:
        """
        Achemine un `OkxOrderData` (et ses fills éventuels) vers la machine existante correspondante,
        ou crée l'entrée si l'ordre est découvert pour la première fois via REST, puis met à jour les index.
        """
        existing = self.find_machine(
            inst_id=order.inst_id,
            ord_id=order.ord_id,
            cl_ord_id=order.cl_ord_id,
            trading_mode=trading_mode,
            exchange="OKX",
        )
        if existing is None:
            existing = OkxOrderStateMachine.create(
                instrument=instrument,
                side=order.side,
                requested_contracts=order.sz,
                cl_ord_id=order.cl_ord_id,
                ord_id=order.ord_id,
                trading_mode=trading_mode,
                exchange="OKX",
                ord_type=order.ord_type,
                td_mode=order.td_mode or "isolated",
                pos_side=order.pos_side,
                requested_price=order.px,
                initial_state=OrderLifecycleState.UNKNOWN,
                created_at_ms=order.c_time_ms,
                aggregator=self._aggregator,
            )
            self._machines_by_uid[existing.identity.internal_uid] = existing
            self._sync_identity_indexes(existing)

        res = existing.apply_exchange_update(
            order=order,
            fills=fills,
            expect_complete_fills=expect_complete_fills,
        )
        self._sync_identity_indexes(existing)
        return res

    def export_checkpoint(self) -> dict[str, Any]:
        """Exporte l'ensemble du registre et l'agrégateur de fills partagé sans aucun `float`."""
        return {
            "version": self.CHECKPOINT_VERSION,
            "aggregator_checkpoint": self._aggregator.export_checkpoint(),
            "orders": [
                m.export_checkpoint()
                for _, m in sorted(self._machines_by_uid.items(), key=lambda kv: kv[0])
            ],
        }

    @classmethod
    def from_checkpoint(
        cls,
        checkpoint: Mapping[str, Any],
        *,
        instruments_by_id: Mapping[str, OkxSwapInstrument],
    ) -> OkxOrderLifecycleRegistry:
        """Restaure un `OkxOrderLifecycleRegistry` complet depuis un checkpoint mémoire."""
        if not isinstance(checkpoint, Mapping) or checkpoint.get("version") != cls.CHECKPOINT_VERSION:
            raise OkxLifecycleError("Checkpoint OkxOrderLifecycleRegistry invalide ou version non supportée.")

        reg = cls()
        reg._aggregator.restore_checkpoint(checkpoint["aggregator_checkpoint"])
        for ord_ckpt in checkpoint.get("orders", []):
            inst_id = str(ord_ckpt["inst_id"]).strip().upper()
            if inst_id not in instruments_by_id:
                raise OkxInvalidInstrumentError(
                    f"Instrument '{inst_id}' manquant dans 'instruments_by_id' lors de la restauration."
                )
            machine = OkxOrderStateMachine.from_checkpoint(
                ord_ckpt,
                instrument=instruments_by_id[inst_id],
                shared_aggregator=reg._aggregator,
            )
            reg._machines_by_uid[machine.identity.internal_uid] = machine
            reg._sync_identity_indexes(machine)
        return reg
