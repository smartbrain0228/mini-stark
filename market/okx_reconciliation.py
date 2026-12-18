"""
market/okx_reconciliation.py

Couche Python indépendante de normalisation, d'agrégation idempotente des fills
et de réconciliation des exécutions OKX V5 SWAP (Lot OKX B2.2.2).

Principes fondamentaux :
1. Zéro `float` : tous les calculs et validations utilisent exclusivement `Decimal`
   (rejet strict de `float`, `bool`, `NaN`, `Infinity`).
2. Normalisation fidèle aux métadonnées `OkxSwapInstrument` :
   - Contrats linéaires / libellés en actif de base (`ctValCcy == base_ccy`) :
     `base_qty = contracts * ctVal * ctMult`
   - Contrats inverses / libellés en devise de cotation (`ctValCcy == quote_ccy`) :
     `base_qty = (contracts * ctVal * ctMult) / execution_price`
     et prix moyen pondéré harmonique exact :
     `avg_fill_price = sum(contracts_i * ctVal * ctMult) / sum(base_qty_i)`
   - Rejet explicite de toute métadonnée absente, incohérente ou d'instrument discordant.
3. Agrégation déterministe et idempotente par ordre :
   - Déduplication stricte via `billId` et `(instId, ordId, tradeId)`.
   - Tri canonique indépendant de l'ordre d'arrivée réseau/API.
   - Export / restauration d'état sérialisable sans `float` (`export_checkpoint` /
     `from_checkpoint`) préparant la reprise après redémarrage (future table dédiée
     `exchange_processed_fills` dans `data/exchange_journal_outbox.db`, sans modifier
     `data/paper_trading.db`).
4. Comptabilité stricte des commissions, remises (rebates) et PnL :
   - Commission OKX négative (`fee < 0`) -> coût positif (`fee_paid = -fee > 0`).
   - Remise / rebate OKX positif (`fee > 0` ou `rebate > 0`) -> conservé séparément
     (`rebate_earned > 0`), jamais transformé en commission négative.
   - Séparation stricte par devise (`fees_by_ccy`, `rebates_by_ccy`), interdiction de
     sommer deux devises distinctes sans conversion explicite (`OkxMultiCurrencyFeeError`).
   - Distinction `gross_pnl`, commissions/rebates et `net_pnl` sans double déduction,
     avec marquage explicite `is_final_position_pnl=False`.
5. Réconciliation pure sans effet de bord :
   - Aucune requête réseau, aucun ordre envoyé/annulé, aucun couplage à `OrderManager`,
     `ExecutionEngine`, `SlotOrchestrator` ou au moteur `PAPER`.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal, localcontext
from enum import Enum
from types import MappingProxyType
from typing import Any, Iterable, Mapping

from market.okx_futures_gateway import OkxGatewayError
from market.okx_instruments import (
    OkxInstrumentConversionError,
    OkxInvalidInstrumentError,
    OkxSwapInstrument,
    contracts_to_base_quantity,
    parse_positive_decimal,
    parse_strict_decimal,
)
from market.okx_models import OkxFillData, OkxOrderData, OkxPositionData


# ==============================================================================
# Exceptions spécialisées B2.2.2
# ==============================================================================


class OkxReconciliationError(OkxGatewayError, ValueError):
    """Erreur de validation, de normalisation ou d'intégrité lors de la réconciliation OKX."""


class OkxMultiCurrencyFeeError(OkxReconciliationError):
    """Tentative interdite d'agréger en un scalaire unique des frais/remises multi-devises."""


# ==============================================================================
# États normalisés d'ordre et statuts de réconciliation
# ==============================================================================


class NormalizedOrderState(str, Enum):
    """État réel normalisé d'un ordre OKX vérifié par ses données d'exécution."""

    PENDING = "PENDING"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"


class ReconciliationStatus(str, Enum):
    """Résultat explicite de la réconciliation entre un ordre OKX et ses fills."""

    RECONCILED = "RECONCILED"
    PENDING_DATA = "PENDING_DATA"
    INCONSISTENT = "INCONSISTENT"
    DUPLICATE_FILL = "DUPLICATE_FILL"


# ==============================================================================
# Utilitaires internes de validation Decimal stricte (zéro float)
# ==============================================================================

_PRICE_QUANTUM = Decimal("0.000000000000000001")  # 18 décimales max pour prix moyens non entiers
_BASE_QUANTUM = Decimal("0.000000000000000001")


def _require_decimal(value: Any, field_name: str) -> Decimal:
    return parse_strict_decimal(value, field_name, error_cls=OkxReconciliationError)


def _require_opt_decimal(value: Any, field_name: str) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, str) and not value.strip():
        return None
    return parse_strict_decimal(value, field_name, error_cls=OkxReconciliationError)


def _require_positive_decimal(value: Any, field_name: str) -> Decimal:
    return parse_positive_decimal(value, field_name, error_cls=OkxReconciliationError)


def _normalize_dec(val: Decimal) -> Decimal:
    if val == Decimal("0"):
        return Decimal("0")
    normalized = val.normalize()
    # Éviter la notation scientifique d'exposant positif (ex. Decimal('1E+2') -> Decimal('100'))
    sign, digits, exponent = normalized.as_tuple()
    if isinstance(exponent, int) and exponent > 0:
        return Decimal((sign, digits + (0,) * exponent, 0))
    return normalized


def _validate_instrument(instrument: Any, expected_inst_id: str | None = None) -> OkxSwapInstrument:
    if not isinstance(instrument, OkxSwapInstrument):
        raise OkxInvalidInstrumentError(
            f"OkxSwapInstrument valide requis pour la normalisation (reçu : {type(instrument).__name__})."
        )
    if not instrument.is_base_valued_contract and not instrument.is_quote_valued_contract:
        raise OkxInstrumentConversionError(
            f"Métadonnées ctValCcy='{instrument.ct_val_ccy}' insuffisantes ou ambiguës sur "
            f"'{instrument.inst_id}' (base='{instrument.base_ccy}', quote='{instrument.quote_ccy}')."
        )
    if expected_inst_id is not None and instrument.inst_id != expected_inst_id.strip().upper():
        raise OkxReconciliationError(
            f"Incohérence d'instrument : donnée OKX='{expected_inst_id}' vs instrument='{instrument.inst_id}'."
        )
    return instrument


def _split_okx_fee_and_rebate(
    raw_fee: Decimal | None,
    fee_ccy: str,
    *,
    raw_rebate: Decimal | None = None,
    rebate_ccy: str = "",
    context: str,
) -> tuple[dict[str, Decimal], dict[str, Decimal]]:
    """
    Applique la convention comptable Stark :
    - `raw_fee < 0` sur OKX -> commission payée positive (`fee_paid = -raw_fee > 0`) dans `fee_ccy`.
    - `raw_fee > 0` sur OKX -> remise maker positive (`rebate_earned = raw_fee > 0`) dans `fee_ccy`
      (uniquement si `raw_rebate` ne porte pas déjà ce même montant).
    - `raw_rebate > 0` sur OKX -> remise positive additionnelle dans `rebate_ccy`.
    - `raw_rebate < 0` -> erreur explicite (un rebate ne peut pas être négatif).
    """
    fees_by_ccy: dict[str, Decimal] = {}
    rebates_by_ccy: dict[str, Decimal] = {}

    clean_fee_ccy = fee_ccy.strip().upper() if fee_ccy else ""
    clean_rebate_ccy = rebate_ccy.strip().upper() if rebate_ccy else ""

    if raw_fee is not None:
        fee_val = _require_decimal(raw_fee, f"{context}.fee")
        if fee_val < Decimal("0"):
            if not clean_fee_ccy:
                raise OkxReconciliationError(
                    f"Devise 'feeCcy' manquante pour une commission non nulle ({fee_val}) dans {context}."
                )
            fees_by_ccy[clean_fee_ccy] = _normalize_dec(-fee_val)
        elif fee_val > Decimal("0"):
            if not clean_fee_ccy:
                raise OkxReconciliationError(
                    f"Devise 'feeCcy' manquante pour un rebate positif ({fee_val}) dans {context}."
                )
            # Sur un fill OKX, `raw_rebate` est None et un rebate maker est transmis via `fee > 0`.
            # Sur un ordre OKX, si `rebate` est absent ou nul, `fee > 0` représente le rebate.
            if raw_rebate is None or _require_decimal(raw_rebate, f"{context}.rebate") == Decimal("0"):
                rebates_by_ccy[clean_fee_ccy] = _normalize_dec(fee_val)

    if raw_rebate is not None:
        reb_val = _require_decimal(raw_rebate, f"{context}.rebate")
        if reb_val < Decimal("0"):
            raise OkxReconciliationError(
                f"Champ 'rebate' négatif invalide ({reb_val}) dans {context}."
            )
        if reb_val > Decimal("0"):
            target_ccy = clean_rebate_ccy or clean_fee_ccy
            if not target_ccy:
                raise OkxReconciliationError(
                    f"Devise 'rebateCcy' manquante pour un rebate positif ({reb_val}) dans {context}."
                )
            prev = rebates_by_ccy.get(target_ccy, Decimal("0"))
            with localcontext() as ctx:
                ctx.prec = 50
                rebates_by_ccy[target_ccy] = _normalize_dec(prev + reb_val)

    return fees_by_ccy, rebates_by_ccy


def _compute_net_pnl_if_compatible(
    gross_pnl: Decimal | None,
    pnl_ccy: str,
    fees_by_ccy: Mapping[str, Decimal],
    rebates_by_ccy: Mapping[str, Decimal],
) -> tuple[Decimal | None, bool]:
    """
    Calcule `net_pnl = gross_pnl - fee_paid(pnl_ccy) + rebate_earned(pnl_ccy)` sans double déduction,
    uniquement lorsqu'aucune commission ni remise n'est libellée dans une devise différente de `pnl_ccy`.
    Retourne `(net_pnl, has_cross_currency_fees)`.
    """
    target_ccy = pnl_ccy.strip().upper()
    other_fee_ccys = {ccy for ccy, amt in fees_by_ccy.items() if amt != Decimal("0") and ccy != target_ccy}
    other_reb_ccys = {ccy for ccy, amt in rebates_by_ccy.items() if amt != Decimal("0") and ccy != target_ccy}
    has_cross_ccy = bool(other_fee_ccys or other_reb_ccys)

    if gross_pnl is None:
        return None, has_cross_ccy
    if has_cross_ccy:
        return None, True

    with localcontext() as ctx:
        ctx.prec = 50
        fee_same = fees_by_ccy.get(target_ccy, Decimal("0"))
        reb_same = rebates_by_ccy.get(target_ccy, Decimal("0"))
        net_val = _normalize_dec(gross_pnl - fee_same + reb_same)
        return net_val, False


def _extract_single_ccy_amount(
    bucket: Mapping[str, Decimal],
    *,
    expected_ccy: str | None = None,
    label: str = "commission",
) -> tuple[Decimal, str | None]:
    non_zero = {ccy: amt for ccy, amt in bucket.items() if amt != Decimal("0")}
    if not non_zero:
        if expected_ccy is not None:
            return Decimal("0"), expected_ccy.strip().upper()
        if len(bucket) == 1:
            only_ccy = next(iter(bucket.keys()))
            return Decimal("0"), only_ccy
        return Decimal("0"), None

    if len(non_zero) > 1:
        ccys = ", ".join(sorted(non_zero.keys()))
        raise OkxMultiCurrencyFeeError(
            f"Impossible d'agréger sans conversion explicite des {label}s dans plusieurs devises ({ccys})."
        )

    only_ccy, only_amt = next(iter(non_zero.items()))
    if expected_ccy is not None and only_ccy != expected_ccy.strip().upper():
        raise OkxMultiCurrencyFeeError(
            f"Devise de {label} '{only_ccy}' différente de la devise attendue '{expected_ccy}'."
        )
    return only_amt, only_ccy


# ==============================================================================
# Identification canonique d'un fill OKX
# ==============================================================================


def build_fill_uid(fill: OkxFillData) -> str:
    """
    Construit l'identifiant canonique déterministe d'un fill OKX pour la déduplication.
    Exige au moins `bill_id` ou `trade_id` non vide afin de garantir l'idempotence.
    """
    if not isinstance(fill, OkxFillData):
        raise OkxReconciliationError(f"OkxFillData attendu (reçu : {type(fill).__name__}).")

    inst_id = fill.inst_id.strip().upper()
    ord_id = fill.ord_id.strip()
    if not inst_id or not ord_id:
        raise OkxReconciliationError("Un fill OKX doit posséder 'inst_id' et 'ord_id' non vides.")

    bill_id = fill.bill_id.strip()
    trade_id = fill.trade_id.strip()

    if bill_id:
        return f"{inst_id}|ord:{ord_id}|bill:{bill_id}"
    if trade_id:
        return f"{inst_id}|ord:{ord_id}|trade:{trade_id}"

    raise OkxReconciliationError(
        f"Impossible d'identifier de manière unique un fill sur '{inst_id}' (ordId={ord_id}) : "
        "'billId' et 'tradeId' sont tous deux vides."
    )


# ==============================================================================
# Modèles immuables d'exécution normalisée et de réconciliation
# ==============================================================================


@dataclass(frozen=True, slots=True)
class NormalizedFillEvent:
    """Événement d'exécution individuel (fill) normalisé en actif de base et en `Decimal`."""

    fill_uid: str
    inst_id: str
    ord_id: str
    cl_ord_id: str
    trade_id: str
    bill_id: str
    side: str
    pos_side: str
    exec_type: str
    base_ccy: str
    quote_ccy: str
    settle_ccy: str
    fill_contracts: Decimal
    fill_base_qty: Decimal
    fill_price: Decimal
    fee_paid: Decimal
    rebate_earned: Decimal
    fee_ccy: str
    gross_pnl: Decimal | None
    net_pnl: Decimal | None
    pnl_ccy: str
    has_cross_currency_fee: bool
    is_final_position_pnl: bool
    executed_at_ms: int | None

    def to_checkpoint_dict(self) -> dict[str, Any]:
        """Sérialise le fill normalisé en types primitifs exacts (aucun `float`)."""
        return {
            "fill_uid": self.fill_uid,
            "inst_id": self.inst_id,
            "ord_id": self.ord_id,
            "cl_ord_id": self.cl_ord_id,
            "trade_id": self.trade_id,
            "bill_id": self.bill_id,
            "side": self.side,
            "pos_side": self.pos_side,
            "exec_type": self.exec_type,
            "base_ccy": self.base_ccy,
            "quote_ccy": self.quote_ccy,
            "settle_ccy": self.settle_ccy,
            "fill_contracts": str(self.fill_contracts),
            "fill_base_qty": str(self.fill_base_qty),
            "fill_price": str(self.fill_price),
            "fee_paid": str(self.fee_paid),
            "rebate_earned": str(self.rebate_earned),
            "fee_ccy": self.fee_ccy,
            "gross_pnl": str(self.gross_pnl) if self.gross_pnl is not None else None,
            "net_pnl": str(self.net_pnl) if self.net_pnl is not None else None,
            "pnl_ccy": self.pnl_ccy,
            "has_cross_currency_fee": self.has_cross_currency_fee,
            "is_final_position_pnl": self.is_final_position_pnl,
            "executed_at_ms": self.executed_at_ms,
        }

    @classmethod
    def from_checkpoint_dict(cls, data: Mapping[str, Any]) -> NormalizedFillEvent:
        if not isinstance(data, Mapping):
            raise OkxReconciliationError("Entrée de checkpoint NormalizedFillEvent invalide.")
        ts_raw = data.get("executed_at_ms")
        if isinstance(ts_raw, bool) or isinstance(ts_raw, float):
            raise OkxReconciliationError("executed_at_ms invalide dans le checkpoint (float/bool interdit).")
        executed_at_ms = int(ts_raw) if ts_raw is not None else None

        return cls(
            fill_uid=str(data["fill_uid"]),
            inst_id=str(data["inst_id"]),
            ord_id=str(data["ord_id"]),
            cl_ord_id=str(data.get("cl_ord_id", "")),
            trade_id=str(data.get("trade_id", "")),
            bill_id=str(data.get("bill_id", "")),
            side=str(data["side"]),
            pos_side=str(data.get("pos_side", "")),
            exec_type=str(data.get("exec_type", "")),
            base_ccy=str(data["base_ccy"]),
            quote_ccy=str(data["quote_ccy"]),
            settle_ccy=str(data["settle_ccy"]),
            fill_contracts=_require_positive_decimal(data.get("fill_contracts"), "checkpoint.fill_contracts"),
            fill_base_qty=_require_positive_decimal(data.get("fill_base_qty"), "checkpoint.fill_base_qty"),
            fill_price=_require_positive_decimal(data.get("fill_price"), "checkpoint.fill_price"),
            fee_paid=_require_decimal(data.get("fee_paid"), "checkpoint.fee_paid"),
            rebate_earned=_require_decimal(data.get("rebate_earned"), "checkpoint.rebate_earned"),
            fee_ccy=str(data.get("fee_ccy", "")),
            gross_pnl=_require_opt_decimal(data.get("gross_pnl"), "checkpoint.gross_pnl"),
            net_pnl=_require_opt_decimal(data.get("net_pnl"), "checkpoint.net_pnl"),
            pnl_ccy=str(data["pnl_ccy"]),
            has_cross_currency_fee=bool(data.get("has_cross_currency_fee", False)),
            is_final_position_pnl=bool(data.get("is_final_position_pnl", False)),
            executed_at_ms=executed_at_ms,
        )


@dataclass(frozen=True, slots=True)
class FillIngestionResult:
    """Résultat unitaire de l'ingestion idempotente d'un fill dans `OkxOrderFillAggregator`."""

    fill_uid: str
    accepted: bool
    is_duplicate: bool
    normalized_fill: NormalizedFillEvent


@dataclass(frozen=True, slots=True)
class AggregatedFillsSummary:
    """Agrégat déterministe et idempotent de tous les fills connus d'un même ordre OKX."""

    inst_id: str
    ord_id: str
    cl_ord_id: str
    base_ccy: str
    quote_ccy: str
    settle_ccy: str
    fill_count: int
    duplicate_count: int
    duplicate_fill_uids: tuple[str, ...]
    executed_contracts: Decimal
    executed_qty: Decimal
    average_fill_price: Decimal | None
    fees_by_ccy: Mapping[str, Decimal]
    rebates_by_ccy: Mapping[str, Decimal]
    gross_pnl: Decimal | None
    net_pnl: Decimal | None
    pnl_ccy: str
    has_multi_currency_fees: bool
    has_cross_currency_pnl_fees: bool
    is_final_position_pnl: bool
    first_fill_ts_ms: int | None
    last_fill_ts_ms: int | None
    fills: tuple[NormalizedFillEvent, ...]

    def fee_paid_for(self, ccy: str) -> Decimal:
        return self.fees_by_ccy.get(ccy.strip().upper(), Decimal("0"))

    def rebate_earned_for(self, ccy: str) -> Decimal:
        return self.rebates_by_ccy.get(ccy.strip().upper(), Decimal("0"))

    def total_fee_single_ccy(self, expected_ccy: str | None = None) -> tuple[Decimal, str | None]:
        """Retourne `(total_fee_paid, ccy)` si une seule devise de frais est présente, sinon lève `OkxMultiCurrencyFeeError`."""
        return _extract_single_ccy_amount(self.fees_by_ccy, expected_ccy=expected_ccy, label="commission")

    def total_rebate_single_ccy(self, expected_ccy: str | None = None) -> tuple[Decimal, str | None]:
        """Retourne `(total_rebate_earned, ccy)` si une seule devise de remise est présente, sinon lève `OkxMultiCurrencyFeeError`."""
        return _extract_single_ccy_amount(self.rebates_by_ccy, expected_ccy=expected_ccy, label="remise")


@dataclass(frozen=True, slots=True)
class NormalizedOrderExecution:
    """
    État d'exécution normalisé d'un ordre OKX V5 en contrats et en actif de base (`base_ccy`).

    Conventions sur les quantités :
    - `requested_qty` : quantité initialement demandée en actif de base.
    - `executed_qty` : quantité cumulée exécutée en actif de base.
    - `remaining_qty` : quantité restant réellement à exécuter sur le carnet (`> 0` uniquement
      pour `PENDING` et `PARTIALLY_FILLED` ; `Decimal("0")` pour les états terminaux `FILLED`,
      `CANCELED`, `REJECTED`).
    - `unfilled_qty` : écart comptable non exécuté (`max(0, requested_qty - executed_qty)`),
      conservant la portion annulée lorsque `state == CANCELED` après exécution partielle.
    """

    inst_id: str
    ord_id: str
    cl_ord_id: str
    side: str
    pos_side: str
    td_mode: str
    ord_type: str
    raw_okx_state: str
    state: NormalizedOrderState
    base_ccy: str
    quote_ccy: str
    settle_ccy: str
    requested_contracts: Decimal
    executed_contracts: Decimal
    remaining_contracts: Decimal
    unfilled_contracts: Decimal
    requested_qty: Decimal
    executed_qty: Decimal
    remaining_qty: Decimal
    unfilled_qty: Decimal
    requested_price: Decimal | None
    average_fill_price: Decimal | None
    fees_by_ccy: Mapping[str, Decimal]
    rebates_by_ccy: Mapping[str, Decimal]
    gross_pnl: Decimal | None
    net_pnl: Decimal | None
    pnl_ccy: str
    has_open_exposure: bool
    had_partial_fill_before_cancel: bool
    is_terminal: bool
    is_reconciled: bool
    is_final_position_pnl: bool
    created_at_ms: int | None
    updated_at_ms: int | None

    def fee_paid_for(self, ccy: str) -> Decimal:
        return self.fees_by_ccy.get(ccy.strip().upper(), Decimal("0"))

    def rebate_earned_for(self, ccy: str) -> Decimal:
        return self.rebates_by_ccy.get(ccy.strip().upper(), Decimal("0"))

    def total_fee_single_ccy(self, expected_ccy: str | None = None) -> tuple[Decimal, str | None]:
        return _extract_single_ccy_amount(self.fees_by_ccy, expected_ccy=expected_ccy, label="commission")

    def total_rebate_single_ccy(self, expected_ccy: str | None = None) -> tuple[Decimal, str | None]:
        return _extract_single_ccy_amount(self.rebates_by_ccy, expected_ccy=expected_ccy, label="remise")


@dataclass(frozen=True, slots=True)
class OrderReconciliationResult:
    """Résultat complet et explicite de la réconciliation d'un ordre OKX et de ses fills."""

    status: ReconciliationStatus
    inst_id: str
    ord_id: str
    normalized_order: NormalizedOrderExecution | None
    fills_summary: AggregatedFillsSummary
    order_executed_contracts: Decimal | None
    fills_executed_contracts: Decimal
    order_executed_qty: Decimal | None
    fills_executed_qty: Decimal
    discrepancy_contracts: Decimal | None
    discrepancy_base_qty: Decimal | None
    missing_contracts: Decimal
    missing_base_qty: Decimal | None
    missing_data: tuple[str, ...]
    issues: tuple[str, ...]
    duplicate_fill_uids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class NormalizedPositionSnapshot:
    """Snapshot normalisé en lecture seule d'une position ouverte OKX (`OkxPositionData`)."""

    inst_id: str
    pos_id: str
    mgn_mode: str
    pos_side: str
    direction: str  # "LONG", "SHORT", ou "FLAT"
    base_ccy: str
    quote_ccy: str
    settle_ccy: str
    signed_contracts: Decimal
    abs_contracts: Decimal
    base_qty: Decimal
    avg_entry_price: Decimal | None
    mark_price: Decimal | None
    liquidation_price: Decimal | None
    unrealized_pnl: Decimal | None
    realized_pnl: Decimal | None
    fee_paid: Decimal
    rebate_earned: Decimal
    funding_fee: Decimal | None
    ccy: str
    updated_at_ms: int | None


# ==============================================================================
# Fonctions pures de normalisation unitaire (Fill & Position)
# ==============================================================================


def normalize_okx_fill(
    fill: OkxFillData,
    instrument: OkxSwapInstrument,
) -> NormalizedFillEvent:
    """
    Normalise un `OkxFillData` brut en `NormalizedFillEvent` avec conversion exacte
    des contrats vers l'actif de base (linéaire ou inverse avec `ctMult`), séparation
    stricte commission positive vs rebate positif, et calcul du PnL net sans double déduction.
    """
    if not isinstance(fill, OkxFillData):
        raise OkxReconciliationError(f"OkxFillData attendu (reçu : {type(fill).__name__}).")

    _validate_instrument(instrument, expected_inst_id=fill.inst_id)
    fill_uid = build_fill_uid(fill)

    fill_contracts = _require_positive_decimal(fill.fill_sz, "fill.fill_sz")
    fill_price = _require_positive_decimal(fill.fill_px, "fill.fill_px")
    gross_pnl = _require_opt_decimal(fill.fill_pnl, "fill.fill_pnl")
    raw_fee = _require_opt_decimal(fill.fee, "fill.fee")

    if fill.ts_ms is not None and (isinstance(fill.ts_ms, bool) or isinstance(fill.ts_ms, float)):
        raise OkxReconciliationError("fill.ts_ms invalide (float/bool interdit).")
    if fill.fill_time_ms is not None and (isinstance(fill.fill_time_ms, bool) or isinstance(fill.fill_time_ms, float)):
        raise OkxReconciliationError("fill.fill_time_ms invalide (float/bool interdit).")

    # Conversion contrats -> base_ccy via les métadonnées exactes de l'instrument (B2.1)
    fill_base_qty = contracts_to_base_quantity(
        instrument,
        fill_contracts,
        reference_price=fill_price,
        validate_contracts=False,
        require_live=False,
    )
    if fill_base_qty <= Decimal("0"):
        raise OkxReconciliationError(
            f"Quantité de base normalisée nulle ou négative ({fill_base_qty}) pour le fill '{fill_uid}'."
        )

    fees_by_ccy, rebates_by_ccy = _split_okx_fee_and_rebate(
        raw_fee,
        fill.fee_ccy,
        context=f"fill[{fill_uid}]",
    )
    fee_ccy = fill.fee_ccy.strip().upper() if fill.fee_ccy else ""
    fee_paid = fees_by_ccy.get(fee_ccy, Decimal("0")) if fee_ccy else Decimal("0")
    rebate_earned = rebates_by_ccy.get(fee_ccy, Decimal("0")) if fee_ccy else Decimal("0")

    pnl_ccy = instrument.settle_ccy
    net_pnl, has_cross_ccy = _compute_net_pnl_if_compatible(
        gross_pnl,
        pnl_ccy,
        fees_by_ccy,
        rebates_by_ccy,
    )

    executed_at_ms = fill.fill_time_ms if fill.fill_time_ms is not None else fill.ts_ms

    return NormalizedFillEvent(
        fill_uid=fill_uid,
        inst_id=instrument.inst_id,
        ord_id=fill.ord_id.strip(),
        cl_ord_id=fill.cl_ord_id.strip(),
        trade_id=fill.trade_id.strip(),
        bill_id=fill.bill_id.strip(),
        side=fill.side.strip().lower(),
        pos_side=fill.pos_side.strip().lower(),
        exec_type=fill.exec_type.strip().upper(),
        base_ccy=instrument.base_ccy,
        quote_ccy=instrument.quote_ccy,
        settle_ccy=instrument.settle_ccy,
        fill_contracts=_normalize_dec(fill_contracts),
        fill_base_qty=_normalize_dec(fill_base_qty),
        fill_price=_normalize_dec(fill_price),
        fee_paid=fee_paid,
        rebate_earned=rebate_earned,
        fee_ccy=fee_ccy,
        gross_pnl=_normalize_dec(gross_pnl) if gross_pnl is not None else None,
        net_pnl=net_pnl,
        pnl_ccy=pnl_ccy,
        has_cross_currency_fee=has_cross_ccy,
        is_final_position_pnl=False,
        executed_at_ms=executed_at_ms,
    )


def normalize_okx_position(
    position: OkxPositionData,
    instrument: OkxSwapInstrument,
) -> NormalizedPositionSnapshot:
    """
    Normalise un `OkxPositionData` en `NormalizedPositionSnapshot` (lecture seule, `Decimal` strict).
    """
    if not isinstance(position, OkxPositionData):
        raise OkxReconciliationError(f"OkxPositionData attendu (reçu : {type(position).__name__}).")

    _validate_instrument(instrument, expected_inst_id=position.inst_id)
    signed_contracts = _require_decimal(position.pos, "position.pos")
    abs_contracts = abs(signed_contracts)
    avg_px = _require_opt_decimal(position.avg_px, "position.avg_px")
    mark_px = _require_opt_decimal(position.mark_px, "position.mark_px")
    liq_px = _require_opt_decimal(position.liq_px, "position.liq_px")
    upl = _require_opt_decimal(position.upl, "position.upl")
    realized_pnl = _require_opt_decimal(position.realized_pnl, "position.realized_pnl")
    raw_fee = _require_opt_decimal(position.fee, "position.fee")
    funding_fee = _require_opt_decimal(position.funding_fee, "position.funding_fee")

    if abs_contracts == Decimal("0"):
        direction = "FLAT"
        base_qty = Decimal("0")
    else:
        pos_side = position.pos_side.strip().lower()
        if pos_side == "long":
            direction = "LONG"
        elif pos_side == "short":
            direction = "SHORT"
        else:
            direction = "LONG" if signed_contracts > Decimal("0") else "SHORT"

        ref_px = avg_px if avg_px is not None else mark_px
        base_qty = contracts_to_base_quantity(
            instrument,
            abs_contracts,
            reference_price=ref_px,
            validate_contracts=False,
            require_live=False,
        )

    pos_ccy = position.ccy.strip().upper() or instrument.settle_ccy
    fees_by_ccy, rebates_by_ccy = _split_okx_fee_and_rebate(
        raw_fee,
        pos_ccy,
        context=f"position[{instrument.inst_id}]",
    )

    return NormalizedPositionSnapshot(
        inst_id=instrument.inst_id,
        pos_id=position.pos_id.strip(),
        mgn_mode=position.mgn_mode.strip().lower(),
        pos_side=position.pos_side.strip().lower(),
        direction=direction,
        base_ccy=instrument.base_ccy,
        quote_ccy=instrument.quote_ccy,
        settle_ccy=instrument.settle_ccy,
        signed_contracts=_normalize_dec(signed_contracts),
        abs_contracts=_normalize_dec(abs_contracts),
        base_qty=_normalize_dec(base_qty),
        avg_entry_price=_normalize_dec(avg_px) if avg_px is not None else None,
        mark_price=_normalize_dec(mark_px) if mark_px is not None else None,
        liquidation_price=_normalize_dec(liq_px) if liq_px is not None else None,
        unrealized_pnl=_normalize_dec(upl) if upl is not None else None,
        realized_pnl=_normalize_dec(realized_pnl) if realized_pnl is not None else None,
        fee_paid=fees_by_ccy.get(pos_ccy, Decimal("0")),
        rebate_earned=rebates_by_ccy.get(pos_ccy, Decimal("0")),
        funding_fee=_normalize_dec(funding_fee) if funding_fee is not None else None,
        ccy=pos_ccy,
        updated_at_ms=position.u_time_ms,
    )


# ==============================================================================
# Agrégateur déterministe et idempotent de fills par ordre (avec checkpoint reprise)
# ==============================================================================


def _canonical_fill_sort_key(item: NormalizedFillEvent) -> tuple[int, int, str, str, str]:
    """
    Clé de tri canonique indépendante de l'ordre d'arrivée API/WebSocket :
    1. Présence d'un timestamp (`0` si présent, `1` sinon) puis valeur `executed_at_ms` croissante.
    2. `bill_id` lexicographique.
    3. `trade_id` lexicographique.
    4. `fill_uid` canonique.
    """
    if item.executed_at_ms is None:
        return (1, 0, item.bill_id, item.trade_id, item.fill_uid)
    return (0, item.executed_at_ms, item.bill_id, item.trade_id, item.fill_uid)


def _compute_weighted_average_price(
    fills: tuple[NormalizedFillEvent, ...],
    instrument: OkxSwapInstrument,
) -> tuple[Decimal, Decimal, Decimal | None]:
    """
    Calcule de façon déterministe en haute précision (`prec=50`) :
    - `total_contracts`
    - `total_base_qty`
    - `average_fill_price` :
      * Contrat linéaire (`ctValCcy == base_ccy`) :
        `sum(fill_contracts_i * fill_price_i) / sum(fill_contracts_i)`
      * Contrat inverse (`ctValCcy == quote_ccy`) :
        moyenne harmonique pondérée par la valeur notionnelle `quote_ccy` :
        `sum(fill_contracts_i * ctVal * ctMult) / sum((fill_contracts_i * ctVal * ctMult) / fill_price_i)`
    """
    if not fills:
        return Decimal("0"), Decimal("0"), None

    with localcontext() as ctx:
        ctx.prec = 50
        unit_val = instrument.ct_val * instrument.ct_mult
        total_contracts = Decimal("0")

        if instrument.is_base_valued_contract:
            weighted_px_num = Decimal("0")
            for f in fills:
                total_contracts += f.fill_contracts
                weighted_px_num += f.fill_contracts * f.fill_price
            total_base = total_contracts * unit_val
            raw_avg_px = weighted_px_num / total_contracts
            quant_base = _normalize_dec(total_base)
            quant_avg_px = _normalize_dec(raw_avg_px.quantize(_PRICE_QUANTUM, rounding=ROUND_HALF_UP))
            return _normalize_dec(total_contracts), quant_base, quant_avg_px

        if instrument.is_quote_valued_contract:
            total_quote_notional = Decimal("0")
            exact_base_sum = Decimal("0")
            for f in fills:
                total_contracts += f.fill_contracts
                notional_i = f.fill_contracts * unit_val
                total_quote_notional += notional_i
                exact_base_sum += notional_i / f.fill_price

            raw_avg_px = total_quote_notional / exact_base_sum
            quant_base = _normalize_dec(exact_base_sum.quantize(_BASE_QUANTUM, rounding=ROUND_HALF_UP))
            quant_avg_px = _normalize_dec(raw_avg_px.quantize(_PRICE_QUANTUM, rounding=ROUND_HALF_UP))
            return _normalize_dec(total_contracts), quant_base, quant_avg_px

        raise OkxInstrumentConversionError(
            f"Convention ctValCcy='{instrument.ct_val_ccy}' non supportée sur '{instrument.inst_id}'."
        )


class OkxOrderFillAggregator:
    """
    Agrégateur en mémoire déterministe et idempotent des fills OKX par `(inst_id, ord_id)`.

    Garantit :
    - Déduplication exacte via `fill_uid`, `(inst_id, bill_id)` et `(inst_id, ord_id, trade_id)`.
    - Rejet d'un doublon contradictoire (même identifiant unique d'exécution mais quantité/prix/ordre différent).
    - Indépendance totale vis-à-vis de l'ordre chronologique de réception des fills.
    - Sérialisation/restauration (`export_checkpoint` / `from_checkpoint`) pour la reprise sans recomptage.
    """

    CHECKPOINT_VERSION = 1

    def __init__(self) -> None:
        self._fills_by_uid: dict[str, NormalizedFillEvent] = {}
        self._bill_index: dict[tuple[str, str], str] = {}
        self._trade_index: dict[tuple[str, str, str], str] = {}
        self._order_fill_uids: dict[tuple[str, str], set[str]] = {}
        self._order_duplicate_uids: dict[tuple[str, str], list[str]] = {}

    @property
    def processed_fill_uids(self) -> frozenset[str]:
        """Ensemble immuable des `fill_uid` déjà traités et mémorisés."""
        return frozenset(self._fills_by_uid.keys())

    def is_fill_known(self, fill: OkxFillData) -> bool:
        """Indique si `fill` correspond à une exécution déjà enregistrée."""
        return self._find_existing_uid(fill) is not None

    def _find_existing_uid(self, fill: OkxFillData) -> str | None:
        uid = build_fill_uid(fill)
        if uid in self._fills_by_uid:
            return uid

        inst_id = fill.inst_id.strip().upper()
        ord_id = fill.ord_id.strip()
        bill_id = fill.bill_id.strip()
        trade_id = fill.trade_id.strip()

        if bill_id:
            existing = self._bill_index.get((inst_id, bill_id))
            if existing is not None:
                return existing
        if trade_id:
            existing = self._trade_index.get((inst_id, ord_id, trade_id))
            if existing is not None:
                return existing
        return None

    @staticmethod
    def _verify_duplicate_consistency(
        existing: NormalizedFillEvent,
        candidate: NormalizedFillEvent,
    ) -> None:
        if (
            existing.inst_id != candidate.inst_id
            or existing.ord_id != candidate.ord_id
            or existing.side != candidate.side
            or existing.fill_contracts != candidate.fill_contracts
            or existing.fill_price != candidate.fill_price
        ):
            raise OkxReconciliationError(
                f"Conflit d'intégrité sur doublon de fill '{candidate.fill_uid}' (existant='{existing.fill_uid}') : "
                f"existant=(ord={existing.ord_id}, sz={existing.fill_contracts}, px={existing.fill_price}) vs "
                f"reçu=(ord={candidate.ord_id}, sz={candidate.fill_contracts}, px={candidate.fill_price})."
            )

    def _register_normalized_fill(self, norm: NormalizedFillEvent) -> None:
        self._fills_by_uid[norm.fill_uid] = norm
        if norm.bill_id:
            self._bill_index[(norm.inst_id, norm.bill_id)] = norm.fill_uid
        if norm.trade_id:
            self._trade_index[(norm.inst_id, norm.ord_id, norm.trade_id)] = norm.fill_uid
        order_key = (norm.inst_id, norm.ord_id)
        if order_key not in self._order_fill_uids:
            self._order_fill_uids[order_key] = set()
        self._order_fill_uids[order_key].add(norm.fill_uid)

    def ingest_fill(
        self,
        fill: OkxFillData,
        instrument: OkxSwapInstrument,
    ) -> FillIngestionResult:
        """
        Normalise et ingère un fill OKX de façon idempotente.
        Si le fill est déjà connu, il n'est pas recompté (`accepted=False, is_duplicate=True`).
        """
        candidate = normalize_okx_fill(fill, instrument)
        existing_uid = self._find_existing_uid(fill)
        order_key = (candidate.inst_id, candidate.ord_id)

        if existing_uid is not None:
            existing = self._fills_by_uid[existing_uid]
            self._verify_duplicate_consistency(existing, candidate)
            if order_key not in self._order_duplicate_uids:
                self._order_duplicate_uids[order_key] = []
            self._order_duplicate_uids[order_key].append(existing_uid)
            return FillIngestionResult(
                fill_uid=existing_uid,
                accepted=False,
                is_duplicate=True,
                normalized_fill=existing,
            )

        # Vérifier la cohérence du side avec les fills déjà enregistrés pour le même ordre
        existing_order_uids = self._order_fill_uids.get(order_key)
        if existing_order_uids:
            sample_uid = next(iter(existing_order_uids))
            sample_fill = self._fills_by_uid[sample_uid]
            if sample_fill.side != candidate.side:
                raise OkxReconciliationError(
                    f"Incohérence de sens ('side') parmi les fills de l'ordre '{candidate.ord_id}' : "
                    f"'{sample_fill.side}' vs '{candidate.side}'."
                )

        self._register_normalized_fill(candidate)
        return FillIngestionResult(
            fill_uid=candidate.fill_uid,
            accepted=True,
            is_duplicate=False,
            normalized_fill=candidate,
        )

    def ingest_fills(
        self,
        fills: Iterable[OkxFillData],
        instrument: OkxSwapInstrument,
    ) -> tuple[FillIngestionResult, ...]:
        """Ingère une séquence de fills (potentiellement dans le désordre ou avec doublons)."""
        results: list[FillIngestionResult] = []
        for fill in fills:
            results.append(self.ingest_fill(fill, instrument))
        return tuple(results)

    def summarize_order(
        self,
        *,
        ord_id: str,
        instrument: OkxSwapInstrument,
        cl_ord_id: str = "",
        extra_duplicate_uids: Iterable[str] = (),
    ) -> AggregatedFillsSummary:
        """
        Construit le résumé agrégé déterministe de tous les fills connus pour `(instrument.inst_id, ord_id)`.
        """
        _validate_instrument(instrument)
        clean_ord_id = ord_id.strip()
        if not clean_ord_id:
            raise OkxReconciliationError("ord_id ne peut pas être vide pour résumer les fills.")

        order_key = (instrument.inst_id, clean_ord_id)
        uids = self._order_fill_uids.get(order_key, set())
        sorted_fills = tuple(
            sorted((self._fills_by_uid[uid] for uid in uids), key=_canonical_fill_sort_key)
        )

        dup_list = list(self._order_duplicate_uids.get(order_key, ()))
        for extra_uid in extra_duplicate_uids:
            dup_list.append(extra_uid)
        duplicate_uids = tuple(dup_list)

        resolved_cl_ord_id = cl_ord_id.strip()
        if not resolved_cl_ord_id:
            for f in sorted_fills:
                if f.cl_ord_id:
                    resolved_cl_ord_id = f.cl_ord_id
                    break

        executed_contracts, executed_qty, avg_px = _compute_weighted_average_price(
            sorted_fills,
            instrument,
        )

        fees_acc: dict[str, Decimal] = {}
        rebates_acc: dict[str, Decimal] = {}
        gross_pnl_acc = Decimal("0")
        has_any_pnl = False
        timestamps: list[int] = []

        with localcontext() as ctx:
            ctx.prec = 50
            for f in sorted_fills:
                if f.fee_paid > Decimal("0"):
                    fees_acc[f.fee_ccy] = _normalize_dec(
                        fees_acc.get(f.fee_ccy, Decimal("0")) + f.fee_paid
                    )
                if f.rebate_earned > Decimal("0"):
                    rebates_acc[f.fee_ccy] = _normalize_dec(
                        rebates_acc.get(f.fee_ccy, Decimal("0")) + f.rebate_earned
                    )
                if f.gross_pnl is not None:
                    has_any_pnl = True
                    gross_pnl_acc += f.gross_pnl
                if f.executed_at_ms is not None:
                    timestamps.append(f.executed_at_ms)

        gross_pnl = _normalize_dec(gross_pnl_acc) if has_any_pnl else None
        all_fee_ccys = {ccy for ccy, v in fees_acc.items() if v != Decimal("0")} | {
            ccy for ccy, v in rebates_acc.items() if v != Decimal("0")
        }
        has_multi_ccy_fees = len(all_fee_ccys) > 1

        pnl_ccy = instrument.settle_ccy
        net_pnl, has_cross_ccy_pnl_fees = _compute_net_pnl_if_compatible(
            gross_pnl,
            pnl_ccy,
            fees_acc,
            rebates_acc,
        )

        first_ts = min(timestamps) if timestamps else None
        last_ts = max(timestamps) if timestamps else None

        return AggregatedFillsSummary(
            inst_id=instrument.inst_id,
            ord_id=clean_ord_id,
            cl_ord_id=resolved_cl_ord_id,
            base_ccy=instrument.base_ccy,
            quote_ccy=instrument.quote_ccy,
            settle_ccy=instrument.settle_ccy,
            fill_count=len(sorted_fills),
            duplicate_count=len(duplicate_uids),
            duplicate_fill_uids=duplicate_uids,
            executed_contracts=executed_contracts,
            executed_qty=executed_qty,
            average_fill_price=avg_px,
            fees_by_ccy=MappingProxyType(dict(sorted(fees_acc.items()))),
            rebates_by_ccy=MappingProxyType(dict(sorted(rebates_acc.items()))),
            gross_pnl=gross_pnl,
            net_pnl=net_pnl,
            pnl_ccy=pnl_ccy,
            has_multi_currency_fees=has_multi_ccy_fees,
            has_cross_currency_pnl_fees=has_cross_ccy_pnl_fees,
            is_final_position_pnl=False,
            first_fill_ts_ms=first_ts,
            last_fill_ts_ms=last_ts,
            fills=sorted_fills,
        )

    def export_checkpoint(self) -> dict[str, Any]:
        """
        Exporte un état JSON-sérialisable déterministe (sans aucun `float`) contenant tous les
        fills déjà traités afin de permettre la reprise après redémarrage sans double comptage.
        """
        ordered_fills = sorted(self._fills_by_uid.values(), key=_canonical_fill_sort_key)
        return {
            "version": self.CHECKPOINT_VERSION,
            "processed_fill_uids": sorted(self._fills_by_uid.keys()),
            "fills": [f.to_checkpoint_dict() for f in ordered_fills],
        }

    def restore_checkpoint(self, checkpoint: Mapping[str, Any]) -> None:
        """Restaure les fills déjà traités depuis un dictionnaire produit par `export_checkpoint()`."""
        if not isinstance(checkpoint, Mapping):
            raise OkxReconciliationError("Checkpoint invalide : dictionnaire attendu.")
        version = checkpoint.get("version")
        if version != self.CHECKPOINT_VERSION:
            raise OkxReconciliationError(
                f"Version de checkpoint non supportée : {version!r} (attendu : {self.CHECKPOINT_VERSION})."
            )
        raw_fills = checkpoint.get("fills")
        if not isinstance(raw_fills, list):
            raise OkxReconciliationError("Champ 'fills' manquant ou invalide dans le checkpoint.")

        for item in raw_fills:
            norm = NormalizedFillEvent.from_checkpoint_dict(item)
            existing_event = self._fills_by_uid.get(norm.fill_uid)
            if existing_event is not None:
                self._verify_duplicate_consistency(existing_event, norm)
                continue
            self._register_normalized_fill(norm)

    @classmethod
    def from_checkpoint(cls, checkpoint: Mapping[str, Any]) -> OkxOrderFillAggregator:
        """Instancie un nouvel `OkxOrderFillAggregator` restauré depuis un checkpoint."""
        agg = cls()
        agg.restore_checkpoint(checkpoint)
        return agg


def aggregate_order_fills(
    fills: Iterable[OkxFillData],
    instrument: OkxSwapInstrument,
    *,
    ord_id: str | None = None,
) -> AggregatedFillsSummary:
    """
    Fonction utilitaire sans état externe : agrège et déduplique une collection de fills
    appartenant au même ordre OKX.
    """
    _validate_instrument(instrument)
    fill_list = list(fills)
    if not fill_list:
        if not ord_id or not ord_id.strip():
            raise OkxReconciliationError("Impossible d'agréger une liste vide de fills sans 'ord_id'.")
        agg = OkxOrderFillAggregator()
        return agg.summarize_order(ord_id=ord_id, instrument=instrument)

    target_ord_id = ord_id.strip() if ord_id else fill_list[0].ord_id.strip()
    for f in fill_list:
        if f.ord_id.strip() != target_ord_id:
            raise OkxReconciliationError(
                f"aggregate_order_fills a reçu des fills d'ordres différents : "
                f"'{target_ord_id}' vs '{f.ord_id.strip()}'."
            )

    agg = OkxOrderFillAggregator()
    agg.ingest_fills(fill_list, instrument)
    return agg.summarize_order(ord_id=target_ord_id, instrument=instrument)


# ==============================================================================
# Normalisation d'ordre et moteur de réconciliation sans effet de bord
# ==============================================================================


def _resolve_normalized_order_state(
    raw_state: str,
    requested_contracts: Decimal,
    executed_contracts: Decimal,
) -> tuple[NormalizedOrderState, list[str]]:
    """
    Détermine `NormalizedOrderState` en refusant de marquer un ordre `FILLED`
    si les quantités exécutées ne confirment pas l'exécution intégrale.
    """
    issues: list[str] = []
    st = raw_state.strip().lower()

    if st == "live":
        if executed_contracts == Decimal("0"):
            return NormalizedOrderState.PENDING, issues
        if executed_contracts < requested_contracts:
            issues.append(
                f"Ordre OKX state='live' alors que executed_contracts={executed_contracts} > 0."
            )
            return NormalizedOrderState.PARTIALLY_FILLED, issues
        issues.append(
            f"Ordre OKX state='live' incohérent avec executed_contracts={executed_contracts} >= requested={requested_contracts}."
        )
        return NormalizedOrderState.PARTIALLY_FILLED, issues

    if st == "partially_filled":
        if executed_contracts <= Decimal("0"):
            issues.append("Ordre OKX state='partially_filled' alors que accFillSz == 0.")
            return NormalizedOrderState.PENDING, issues
        if executed_contracts >= requested_contracts:
            issues.append(
                f"Ordre OKX state='partially_filled' alors que executed_contracts ({executed_contracts}) >= requested ({requested_contracts})."
            )
        return NormalizedOrderState.PARTIALLY_FILLED, issues

    if st == "filled":
        if executed_contracts == requested_contracts:
            return NormalizedOrderState.FILLED, issues
        issues.append(
            f"Ordre OKX state='filled' non confirmé par les quantités : "
            f"executed_contracts={executed_contracts} != requested_contracts={requested_contracts}."
        )
        if executed_contracts <= Decimal("0"):
            return NormalizedOrderState.PENDING, issues
        return NormalizedOrderState.PARTIALLY_FILLED, issues

    if st in ("canceled", "mmp_canceled"):
        if executed_contracts > requested_contracts:
            issues.append(
                f"Ordre OKX annulé avec executed_contracts ({executed_contracts}) > requested_contracts ({requested_contracts})."
            )
        return NormalizedOrderState.CANCELED, issues

    if st in ("rejected", "failed"):
        if executed_contracts > Decimal("0"):
            issues.append(
                f"Ordre OKX rejeté ('{st}') présentant des contrats exécutés non nuls ({executed_contracts})."
            )
        return NormalizedOrderState.REJECTED, issues

    raise OkxReconciliationError(f"État d'ordre OKX non reconnu : {raw_state!r}")


def _convert_order_quantities(
    *,
    instrument: OkxSwapInstrument,
    requested_contracts: Decimal,
    executed_contracts: Decimal,
    unfilled_contracts: Decimal,
    is_terminal: bool,
    order_px: Decimal | None,
    avg_fill_px: Decimal | None,
    reconciled_fills_base_qty: Decimal | None,
    reference_price: Decimal | None,
) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    """
    Convertit `(requested_contracts, executed_contracts, remaining_contracts, unfilled_contracts)`
    en quantités d'actif de base `(requested_qty, executed_qty, remaining_qty, unfilled_qty)`.
    """
    if instrument.is_base_valued_contract:
        requested_qty = contracts_to_base_quantity(
            instrument,
            requested_contracts,
            validate_contracts=False,
            require_live=False,
        )
        if reconciled_fills_base_qty is not None:
            executed_qty = reconciled_fills_base_qty
        elif executed_contracts == Decimal("0"):
            executed_qty = Decimal("0")
        else:
            executed_qty = contracts_to_base_quantity(
                instrument,
                executed_contracts,
                validate_contracts=False,
                require_live=False,
            )

        with localcontext() as ctx:
            ctx.prec = 50
            unfilled_qty = _normalize_dec(max(Decimal("0"), requested_qty - executed_qty))
        remaining_qty = Decimal("0") if is_terminal else unfilled_qty
        return requested_qty, executed_qty, remaining_qty, unfilled_qty

    # Contrat inverse (`ctValCcy == quote_ccy`, ex. BTC-USD-SWAP)
    if reconciled_fills_base_qty is not None:
        executed_qty = reconciled_fills_base_qty
    elif executed_contracts == Decimal("0"):
        executed_qty = Decimal("0")
    else:
        exec_ref_px = avg_fill_px if avg_fill_px is not None else (order_px or reference_price)
        if exec_ref_px is None:
            raise OkxInstrumentConversionError(
                f"Impossible de convertir executed_contracts ({executed_contracts}) en base sur le contrat inverse "
                f"'{instrument.inst_id}' sans prix d'exécution ('avgPx' / fills)."
            )
        executed_qty = contracts_to_base_quantity(
            instrument,
            executed_contracts,
            reference_price=exec_ref_px,
            validate_contracts=False,
            require_live=False,
        )

    if unfilled_contracts == Decimal("0"):
        unfilled_qty = Decimal("0")
        requested_qty = executed_qty
    else:
        req_ref_px = order_px if order_px is not None else (reference_price or avg_fill_px)
        if req_ref_px is None:
            raise OkxInstrumentConversionError(
                f"Impossible de convertir requested_contracts ({requested_contracts}) en base sur le contrat inverse "
                f"'{instrument.inst_id}' sans prix limite 'px' ni 'reference_price'."
            )
        unfilled_qty = contracts_to_base_quantity(
            instrument,
            unfilled_contracts,
            reference_price=req_ref_px,
            validate_contracts=False,
            require_live=False,
        )
        if executed_contracts == Decimal("0"):
            requested_qty = contracts_to_base_quantity(
                instrument,
                requested_contracts,
                reference_price=req_ref_px,
                validate_contracts=False,
                require_live=False,
            )
        else:
            with localcontext() as ctx:
                ctx.prec = 50
                requested_qty = _normalize_dec(executed_qty + unfilled_qty)

    remaining_qty = Decimal("0") if is_terminal else unfilled_qty
    return requested_qty, executed_qty, remaining_qty, unfilled_qty


def reconcile_order_and_fills(
    order: OkxOrderData | None,
    fills: Iterable[OkxFillData] | None,
    instrument: OkxSwapInstrument,
    *,
    aggregator: OkxOrderFillAggregator | None = None,
    expect_complete_fills: bool = True,
    reference_price: Decimal | str | int | None = None,
) -> OrderReconciliationResult:
    """
    Réconcilie un snapshot d'ordre OKX (`OkxOrderData`) avec les fills reçus (`OkxFillData`)
    sans masquer les écarts, sans modifier arbitrairement les quantités, et sans déclencher
    aucune action d'exécution.

    Statuts possibles :
    - `RECONCILED` : l'ordre et la somme des fills concordent exactement (aucun doublon dans ce lot).
    - `DUPLICATE_FILL` : les quantités concordent et un ou plusieurs fills dupliqués ont été détectés
      et ignorés de façon idempotente.
    - `PENDING_DATA` : snapshot d'ordre absent (`order is None`), fills non encore récupérés (`fills is None`
      alors que `accFillSz > 0`), `order.acc_fill_sz is None`, ou mode streaming (`expect_complete_fills=False`)
      en attente des fills restants / d'un snapshot d'ordre plus récent.
    - `INCONSISTENT` : écart entre `order.acc_fill_sz` et la somme des fills fournis, dépassement de `sz`,
      état OKX contradictoire, prix moyen discordant au-delà de `tickSz`, ou fill rattaché à un autre ordre/instrument.
    """
    _validate_instrument(instrument)
    ref_px_dec = _require_positive_decimal(reference_price, "reference_price") if reference_price is not None else None

    active_agg = aggregator if aggregator is not None else OkxOrderFillAggregator()
    batch_duplicate_uids: list[str] = []
    issues: list[str] = []
    missing_data: list[str] = []

    if order is not None:
        if not isinstance(order, OkxOrderData):
            raise OkxReconciliationError(f"OkxOrderData ou None attendu (reçu : {type(order).__name__}).")
        _validate_instrument(instrument, expected_inst_id=order.inst_id)

    fill_list: list[OkxFillData] | None = list(fills) if fills is not None else None

    # Déterminer l'ordId cible
    target_ord_id = ""
    if order is not None:
        target_ord_id = order.ord_id.strip()
    elif fill_list:
        target_ord_id = fill_list[0].ord_id.strip()

    if not target_ord_id:
        raise OkxReconciliationError(
            "Impossible de réconcilier lorsque 'order' est None et qu'aucun fill n'est fourni."
        )

    # Ingérer les fills fournis en vérifiant leur appartenance à l'ordre et à l'instrument
    if fill_list is not None:
        for f in fill_list:
            if not isinstance(f, OkxFillData):
                raise OkxReconciliationError(f"OkxFillData attendu dans 'fills' (reçu : {type(f).__name__}).")
            f_inst = f.inst_id.strip().upper()
            f_ord = f.ord_id.strip()
            if f_inst != instrument.inst_id:
                issues.append(
                    f"Fill '{f.bill_id or f.trade_id}' appartient à l'instrument '{f_inst}' "
                    f"(attendu '{instrument.inst_id}')."
                )
                continue
            if f_ord != target_ord_id:
                issues.append(
                    f"Fill '{f.bill_id or f.trade_id}' appartient à ordId='{f_ord}' "
                    f"(attendu ordId='{target_ord_id}')."
                )
                continue
            if order is not None and f.side.strip().lower() != order.side.strip().lower():
                issues.append(
                    f"Fill '{f.bill_id or f.trade_id}' a side='{f.side}' différent de order.side='{order.side}'."
                )
                continue

            res = active_agg.ingest_fill(f, instrument)
            if res.is_duplicate:
                batch_duplicate_uids.append(res.fill_uid)

    fills_summary = active_agg.summarize_order(
        ord_id=target_ord_id,
        instrument=instrument,
        cl_ord_id=order.cl_ord_id if order is not None else "",
    )
    all_duplicates = fills_summary.duplicate_fill_uids

    # Cas 1 : Snapshot d'ordre pas encore disponible (seuls des fills ont été reçus)
    if order is None:
        missing_data.append("order_snapshot")
        status = ReconciliationStatus.INCONSISTENT if issues else ReconciliationStatus.PENDING_DATA
        return OrderReconciliationResult(
            status=status,
            inst_id=instrument.inst_id,
            ord_id=target_ord_id,
            normalized_order=None,
            fills_summary=fills_summary,
            order_executed_contracts=None,
            fills_executed_contracts=fills_summary.executed_contracts,
            order_executed_qty=None,
            fills_executed_qty=fills_summary.executed_qty,
            discrepancy_contracts=None,
            discrepancy_base_qty=None,
            missing_contracts=Decimal("0"),
            missing_base_qty=Decimal("0"),
            missing_data=tuple(missing_data),
            issues=tuple(issues),
            duplicate_fill_uids=all_duplicates,
        )

    # Validation stricte des champs numériques de l'ordre (zéro float même si instancié manuellement)
    requested_contracts = _require_positive_decimal(order.sz, "order.sz")
    order_px = _require_opt_decimal(order.px, "order.px")
    if order_px is not None and order_px <= Decimal("0"):
        raise OkxReconciliationError(f"order.px doit être > 0 lorsqu'il est renseigné (reçu : {order_px}).")
    order_acc_fill_sz = _require_opt_decimal(order.acc_fill_sz, "order.acc_fill_sz")
    if order_acc_fill_sz is not None and order_acc_fill_sz < Decimal("0"):
        raise OkxReconciliationError(f"order.acc_fill_sz ne peut pas être négatif (reçu : {order_acc_fill_sz}).")
    order_avg_px = _require_opt_decimal(order.avg_px, "order.avg_px")
    if order_avg_px is not None and order_avg_px <= Decimal("0"):
        # Sur certains retours OKX non remplis, avgPx peut valoir "0" : normaliser en None uniquement si accFillSz == 0
        if order_avg_px == Decimal("0") and (order_acc_fill_sz is None or order_acc_fill_sz == Decimal("0")):
            order_avg_px = None
        else:
            raise OkxReconciliationError(f"order.avg_px invalide ({order_avg_px}) sur l'ordre '{target_ord_id}'.")

    raw_order_fee = _require_opt_decimal(order.fee, "order.fee")
    raw_order_rebate = _require_opt_decimal(order.rebate, "order.rebate")
    raw_order_pnl = _require_opt_decimal(order.pnl, "order.pnl")

    # Cas 2 : `accFillSz` absent du snapshot d'ordre
    if order_acc_fill_sz is None:
        missing_data.append("order.acc_fill_sz")
        status = ReconciliationStatus.INCONSISTENT if issues else ReconciliationStatus.PENDING_DATA
        return OrderReconciliationResult(
            status=status,
            inst_id=instrument.inst_id,
            ord_id=target_ord_id,
            normalized_order=None,
            fills_summary=fills_summary,
            order_executed_contracts=None,
            fills_executed_contracts=fills_summary.executed_contracts,
            order_executed_qty=None,
            fills_executed_qty=fills_summary.executed_qty,
            discrepancy_contracts=None,
            discrepancy_base_qty=None,
            missing_contracts=Decimal("0"),
            missing_base_qty=Decimal("0"),
            missing_data=tuple(missing_data),
            issues=tuple(issues),
            duplicate_fill_uids=all_duplicates,
        )

    if order_acc_fill_sz > requested_contracts:
        issues.append(
            f"order.acc_fill_sz ({order_acc_fill_sz}) dépasse order.sz ({requested_contracts})."
        )
    if fills_summary.executed_contracts > requested_contracts:
        issues.append(
            f"La somme des fills ({fills_summary.executed_contracts}) dépasse order.sz ({requested_contracts})."
        )

    # Comparer `order.acc_fill_sz` et `fills_summary.executed_contracts` sans jamais masquer l'écart
    with localcontext() as ctx:
        ctx.prec = 50
        discrepancy_contracts = _normalize_dec(fills_summary.executed_contracts - order_acc_fill_sz)
        missing_contracts = _normalize_dec(
            max(Decimal("0"), order_acc_fill_sz - fills_summary.executed_contracts)
        )

    is_pending_data = False
    if fill_list is None and order_acc_fill_sz > Decimal("0") and fills_summary.fill_count == 0:
        is_pending_data = True
        missing_data.append("fills")
    elif discrepancy_contracts != Decimal("0"):
        if discrepancy_contracts < Decimal("0"):
            missing_data.append("missing_fills")
            if not expect_complete_fills:
                is_pending_data = True
            else:
                issues.append(
                    f"Écart de quantité exécutée : order.acc_fill_sz={order_acc_fill_sz} vs "
                    f"sum(fills)={fills_summary.executed_contracts} (manque {missing_contracts} contrat(s))."
                )
        else:
            # sum(fills) > order.acc_fill_sz
            order_is_non_terminal = order.state.strip().lower() in ("live", "partially_filled")
            snapshot_is_older = (
                not expect_complete_fills
                and order_is_non_terminal
                and fills_summary.executed_contracts <= requested_contracts
                and order.u_time_ms is not None
                and fills_summary.last_fill_ts_ms is not None
                and fills_summary.last_fill_ts_ms > order.u_time_ms
            )
            if snapshot_is_older:
                is_pending_data = True
                missing_data.append("updated_order_snapshot")
            else:
                issues.append(
                    f"Écart de quantité exécutée : sum(fills)={fills_summary.executed_contracts} dépasse "
                    f"order.acc_fill_sz={order_acc_fill_sz} (excédent de {discrepancy_contracts} contrat(s))."
                )

    # Déterminer l'état normalisé de l'ordre à partir des données de l'ordre
    norm_state, state_issues = _resolve_normalized_order_state(
        order.state,
        requested_contracts,
        order_acc_fill_sz,
    )
    issues.extend(state_issues)

    # Vérifier la cohérence du prix moyen lorsque l'ordre et les fills concordent sur les quantités > 0
    if (
        discrepancy_contracts == Decimal("0")
        and order_acc_fill_sz > Decimal("0")
        and order_avg_px is not None
        and fills_summary.average_fill_price is not None
    ):
        with localcontext() as ctx:
            ctx.prec = 50
            px_diff = abs(fills_summary.average_fill_price - order_avg_px)
            if px_diff > instrument.tick_sz:
                issues.append(
                    f"Incohérence de prix moyen au-delà de tickSz ({instrument.tick_sz}) : "
                    f"order.avgPx={order_avg_px} vs fills.average_fill_price={fills_summary.average_fill_price}."
                )

    is_terminal = norm_state in (
        NormalizedOrderState.FILLED,
        NormalizedOrderState.CANCELED,
        NormalizedOrderState.REJECTED,
    )
    with localcontext() as ctx:
        ctx.prec = 50
        unfilled_contracts = _normalize_dec(max(Decimal("0"), requested_contracts - order_acc_fill_sz))
    remaining_contracts = Decimal("0") if is_terminal else unfilled_contracts

    # Conversion exacte des quantités de l'ordre en actif de base (sans écraser `order.acc_fill_sz` en cas d'écart)
    quantities_match = discrepancy_contracts == Decimal("0") and fills_summary.fill_count > 0
    reconciled_base_qty = fills_summary.executed_qty if quantities_match else None
    effective_avg_px = (
        fills_summary.average_fill_price
        if (quantities_match and fills_summary.average_fill_price is not None)
        else order_avg_px
    )

    requested_qty, order_executed_qty, remaining_qty, unfilled_qty = _convert_order_quantities(
        instrument=instrument,
        requested_contracts=requested_contracts,
        executed_contracts=order_acc_fill_sz,
        unfilled_contracts=unfilled_contracts,
        is_terminal=is_terminal,
        order_px=order_px,
        avg_fill_px=effective_avg_px,
        reconciled_fills_base_qty=reconciled_base_qty,
        reference_price=ref_px_dec,
    )

    with localcontext() as ctx:
        ctx.prec = 50
        discrepancy_base_qty = _normalize_dec(fills_summary.executed_qty - order_executed_qty)
        missing_base_qty = _normalize_dec(max(Decimal("0"), order_executed_qty - fills_summary.executed_qty))

    # Sélection des commissions, rebates et PnL :
    # - Si des fills réconciliés sont présents, leur ventilation par devise est la source la plus granulaire.
    # - Sinon (ex. `fills` non encore chargés ou `accFillSz == 0`), repli sur les champs `order.fee` / `order.rebate` / `order.pnl`.
    if fills_summary.fill_count > 0 and quantities_match:
        order_fees_map = fills_summary.fees_by_ccy
        order_rebates_map = fills_summary.rebates_by_ccy
        gross_pnl = fills_summary.gross_pnl if fills_summary.gross_pnl is not None else raw_order_pnl
        net_pnl, _ = _compute_net_pnl_if_compatible(
            gross_pnl,
            instrument.settle_ccy,
            order_fees_map,
            order_rebates_map,
        )
    else:
        f_map, r_map = _split_okx_fee_and_rebate(
            raw_order_fee,
            order.fee_ccy,
            raw_rebate=raw_order_rebate,
            rebate_ccy=order.rebate_ccy,
            context=f"order[{target_ord_id}]",
        )
        order_fees_map = MappingProxyType(dict(sorted(f_map.items())))
        order_rebates_map = MappingProxyType(dict(sorted(r_map.items())))
        gross_pnl = _normalize_dec(raw_order_pnl) if raw_order_pnl is not None else None
        net_pnl, _ = _compute_net_pnl_if_compatible(
            gross_pnl,
            instrument.settle_ccy,
            order_fees_map,
            order_rebates_map,
        )

    # Déterminer le statut final de réconciliation par ordre de sévérité
    has_relevant_duplicates = (
        len(batch_duplicate_uids) > 0
        or (fill_list is None and len(all_duplicates) > 0)
    )
    reported_duplicates = (
        tuple(batch_duplicate_uids) if len(batch_duplicate_uids) > 0 else all_duplicates
    )

    if issues:
        final_status = ReconciliationStatus.INCONSISTENT
    elif is_pending_data:
        final_status = ReconciliationStatus.PENDING_DATA
    elif has_relevant_duplicates:
        final_status = ReconciliationStatus.DUPLICATE_FILL
    else:
        final_status = ReconciliationStatus.RECONCILED

    is_reconciled_flag = final_status in (
        ReconciliationStatus.RECONCILED,
        ReconciliationStatus.DUPLICATE_FILL,
    )

    normalized_order = NormalizedOrderExecution(
        inst_id=instrument.inst_id,
        ord_id=target_ord_id,
        cl_ord_id=order.cl_ord_id.strip(),
        side=order.side.strip().lower(),
        pos_side=order.pos_side.strip().lower(),
        td_mode=order.td_mode.strip().lower(),
        ord_type=order.ord_type.strip().lower(),
        raw_okx_state=order.state.strip().lower(),
        state=norm_state,
        base_ccy=instrument.base_ccy,
        quote_ccy=instrument.quote_ccy,
        settle_ccy=instrument.settle_ccy,
        requested_contracts=_normalize_dec(requested_contracts),
        executed_contracts=_normalize_dec(order_acc_fill_sz),
        remaining_contracts=remaining_contracts,
        unfilled_contracts=unfilled_contracts,
        requested_qty=requested_qty,
        executed_qty=order_executed_qty,
        remaining_qty=remaining_qty,
        unfilled_qty=unfilled_qty,
        requested_price=_normalize_dec(order_px) if order_px is not None else None,
        average_fill_price=_normalize_dec(effective_avg_px) if effective_avg_px is not None else None,
        fees_by_ccy=order_fees_map,
        rebates_by_ccy=order_rebates_map,
        gross_pnl=gross_pnl,
        net_pnl=net_pnl,
        pnl_ccy=instrument.settle_ccy,
        has_open_exposure=(order_acc_fill_sz > Decimal("0")),
        had_partial_fill_before_cancel=(
            norm_state == NormalizedOrderState.CANCELED and order_acc_fill_sz > Decimal("0")
        ),
        is_terminal=is_terminal,
        is_reconciled=is_reconciled_flag,
        is_final_position_pnl=False,
        created_at_ms=order.c_time_ms,
        updated_at_ms=order.u_time_ms,
    )

    return OrderReconciliationResult(
        status=final_status,
        inst_id=instrument.inst_id,
        ord_id=target_ord_id,
        normalized_order=normalized_order,
        fills_summary=fills_summary,
        order_executed_contracts=_normalize_dec(order_acc_fill_sz),
        fills_executed_contracts=fills_summary.executed_contracts,
        order_executed_qty=order_executed_qty,
        fills_executed_qty=fills_summary.executed_qty,
        discrepancy_contracts=discrepancy_contracts,
        discrepancy_base_qty=discrepancy_base_qty,
        missing_contracts=missing_contracts,
        missing_base_qty=missing_base_qty,
        missing_data=tuple(missing_data),
        issues=tuple(issues),
        duplicate_fill_uids=reported_duplicates,
    )
