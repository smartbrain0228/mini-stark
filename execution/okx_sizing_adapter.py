"""
execution/okx_sizing_adapter.py

Adaptateur indépendant hors ligne de dimensionnement et de contrôle du risque pré-exécution
pour les instruments OKX V5 SWAP (Mission STARK — OKX B2.4.1).

Responsabilités :
1. Convertir une quantité en actif de base (issue du `RiskManager` ou fournie en `Decimal`)
   en un nombre exact de contrats OKX SWAP (`sz`) avec arrondi conservateur `LotRoundingMode.DOWN`.
2. Vérifier strictement les bornes de l'instrument : `state == 'live'`, `minSz`,
   `maxLmtSz` (ordre `LIMIT`) ou `maxMktSz` (ordre `MARKET`), et le plafond de levier `lever`.
3. Appliquer des règles d'arrondi conservateur explicites sur `tickSz` pour l'entrée, le SL et le TP :
   - `BUY` (LONG)  : `entry` -> `DOWN`, `stop_loss` -> `UP`, `take_profit` -> `DOWN`
   - `SELL` (SHORT): `entry` -> `UP`,   `stop_loss` -> `DOWN`, `take_profit` -> `UP`
   garantissant que la normalisation de prix n'augmente jamais la perte unitaire ni le risque monétaire prévu.
4. Recalculer l'exposition notionnelle, la marge requise, la quantité réelle en actif de base
   et le risque monétaire effectif après conversion/arrondi, et rejeter tout plan devenu invalide.
5. Générer et valider les identifiants client OKX `clOrdId` et `attachAlgoClOrdId`
   (`1..32` caractères strictement alphanumériques ASCII `[A-Za-z0-9]`, sans `-` ni `_`, uniques).

Contraintes de sécurité B2.4.1 :
- 100 % hors ligne : aucun import réseau, aucun endpoint OKX appelé.
- Zéro calcul financier en `float` : tous les calculs s'exécutent en `Decimal` (`prec=50`).
- Aucune modification de `RiskManager`, `ExecutionEngine` ou `PAPER`.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import (
    ROUND_DOWN,
    Decimal,
    localcontext,
)
from enum import Enum
import math
import re
import secrets
import threading
import time
from typing import Final

from market.okx_instruments import (
    LotRoundingMode,
    OkxInstrumentConversionError,
    OkxInstrumentError,
    OkxInvalidInstrumentError,
    OkxLeverageError,
    OkxMaxSizeError,
    OkxMinSizeError,
    OkxOrderSizingType,
    OkxPriceError,
    OkxQuantityError,
    OkxSwapInstrument,
    PriceRoundingMode,
    base_quantity_to_contracts,
    contracts_to_base_quantity,
    ensure_instrument_tradable,
    normalize_price_to_tick,
    parse_positive_decimal,
    parse_strict_decimal,
    validate_max_size,
)
from strategy.models import TradePlan, TradeSide

# ==============================================================================
# Constantes & Regex OKX V5
# ==============================================================================

_OKX_CLIENT_ID_MIN_LEN: Final[int] = 1
_OKX_CLIENT_ID_MAX_LEN: Final[int] = 32
_OKX_CLIENT_ID_PATTERN: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9]{1,32}$", re.ASCII)
_BASE36_ALPHABET: Final[str] = "0123456789abcdefghijklmnopqrstuvwxyz"
_INVERSE_BASE_QUANT: Final[Decimal] = Decimal("0.000000000000000001")


# ==============================================================================
# Exceptions spécialisées B2.4.1
# ==============================================================================


class OkxSizingError(OkxInstrumentError, ValueError):
    """Erreur de base du dimensionnement et du contrôle de risque OKX SWAP."""


class OkxSizingFloatError(OkxSizingError):
    """Entrée de type `float` détectée dans une interface `Decimal` stricte."""


class OkxSizingInvalidPlanError(OkxSizingError):
    """TradePlan incohérent avant ou après normalisation sur `tickSz`."""


class OkxLeverageExceededError(OkxSizingError, OkxLeverageError):
    """Levier invalide ou supérieur au levier maximal (`lever`) autorisé par l'instrument."""


class OkxRiskDegradationError(OkxSizingError):
    """Violation d'une contrainte de risque maximal, de quantité autorisée ou de marge."""


class OkxClientIdError(OkxSizingError):
    """Identifiant client OKX (`clOrdId` / `attachAlgoClOrdId`) non conforme ou dupliqué."""


# ==============================================================================
# Politiques explicites (Arrondi des Prix & Gestion du Levier)
# ==============================================================================


class LeveragePolicy(str, Enum):
    """Politique appliquée lorsque le levier demandé approche ou dépasse `instrument.lever`."""

    REJECT = "REJECT"
    CAP_WITHOUT_RISK_CHANGE = "CAP_WITHOUT_RISK_CHANGE"


@dataclass(frozen=True, slots=True)
class SidePriceRoundingRule:
    """Règles explicites d'arrondi sur `tickSz` pour un sens de position donné."""

    entry_mode: PriceRoundingMode
    stop_loss_mode: PriceRoundingMode
    take_profit_mode: PriceRoundingMode


@dataclass(frozen=True, slots=True)
class PriceNormalizationPolicy:
    """Politique complète d'arrondi des prix d'entrée, SL et TP pour LONG (`BUY`) et SHORT (`SELL`)."""

    long_rule: SidePriceRoundingRule
    short_rule: SidePriceRoundingRule

    def rule_for_side(self, side: TradeSide) -> SidePriceRoundingRule:
        if side == TradeSide.BUY:
            return self.long_rule
        if side == TradeSide.SELL:
            return self.short_rule
        raise OkxSizingInvalidPlanError(f"Sens de trade non reconnu : {side!r}")


# Politique conservatrice par défaut :
# - BUY (LONG)  : acheter au plus au prix prévu (DOWN), couper au moins au SL prévu (UP -> distance SL réduite ou égale),
#                 viser un TP prudent atteignable sans exiger un tick supplémentaire (DOWN).
# - SELL (SHORT): vendre au moins au prix prévu (UP), couper au plus au SL prévu (DOWN -> distance SL réduite ou égale),
#                 viser un TP prudent atteignable sans exiger un tick supplémentaire (UP).
DEFAULT_CONSERVATIVE_PRICE_POLICY: Final[PriceNormalizationPolicy] = PriceNormalizationPolicy(
    long_rule=SidePriceRoundingRule(
        entry_mode=PriceRoundingMode.DOWN,
        stop_loss_mode=PriceRoundingMode.UP,
        take_profit_mode=PriceRoundingMode.DOWN,
    ),
    short_rule=SidePriceRoundingRule(
        entry_mode=PriceRoundingMode.UP,
        stop_loss_mode=PriceRoundingMode.DOWN,
        take_profit_mode=PriceRoundingMode.UP,
    ),
)


# ==============================================================================
# Formatage Decimal exact sans notation scientifique
# ==============================================================================


def format_okx_decimal(value: Decimal) -> str:
    """
    Formate un `Decimal` fini en chaîne décimale standard acceptée par OKX V5,
    sans jamais émettre de notation scientifique (`1E+2` -> `'100'`).
    """
    if isinstance(value, bool) or not isinstance(value, Decimal) or not value.is_finite():
        raise OkxSizingError(f"Impossible de formater un Decimal invalide : {value!r}")
    plain = format(value, "f")
    if "." in plain:
        plain = plain.rstrip("0").rstrip(".")
    return plain if plain and plain != "-0" else "0"


def _parse_sizing_decimal(
    value: Decimal | str | int,
    field_name: str,
) -> Decimal:
    if isinstance(value, float):
        raise OkxSizingFloatError(
            f"Type 'float' interdit pour '{field_name}' ({value!r}) dans le calcul Decimal strict."
        )
    return parse_strict_decimal(value, field_name, error_cls=OkxSizingError)


def _parse_sizing_positive_decimal(
    value: Decimal | str | int,
    field_name: str,
) -> Decimal:
    dec = _parse_sizing_decimal(value, field_name)
    if dec <= Decimal("0"):
        raise OkxSizingError(
            f"Le champ '{field_name}' doit être strictement positif (reçu : {dec})."
        )
    return dec


def _convert_legacy_boundary_number(
    value: Decimal | str | int | float,
    field_name: str,
) -> Decimal:
    """
    Convertit proprement à la frontière les valeurs issues de `RiskManager` / `TradePlan`
    (qui exposent historiquement des `float` dans Stark) en `Decimal` exact via leur
    représentation textuelle canonique, avant tout calcul financier.
    Rejette `None`, `bool`, `NaN`, `Inf` et toute valeur `<= 0`.
    """
    if value is None or isinstance(value, bool):
        raise OkxSizingInvalidPlanError(
            f"Champ '{field_name}' manquant ou booléen invalide à la frontière RiskManager : {value!r}"
        )
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise OkxSizingInvalidPlanError(f"Decimal non fini pour '{field_name}' : {value!r}")
        dec = value
    elif isinstance(value, int):
        dec = Decimal(value)
    elif isinstance(value, str):
        dec = parse_strict_decimal(value, field_name, error_cls=OkxSizingInvalidPlanError)
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise OkxSizingInvalidPlanError(
                f"Valeur flottante non finie (NaN/Inf) pour '{field_name}' : {value!r}"
            )
        dec = Decimal(str(value))
    else:
        raise OkxSizingInvalidPlanError(
            f"Type non supporté pour '{field_name}' : {type(value).__name__}"
        )

    if dec <= Decimal("0"):
        raise OkxSizingInvalidPlanError(
            f"Le champ '{field_name}' doit être strictement positif (reçu : {dec})."
        )
    return dec


def _resolve_trade_side(side: TradeSide | str) -> TradeSide:
    if isinstance(side, TradeSide):
        return side
    if isinstance(side, str):
        cleaned = side.strip().upper()
        if cleaned in ("BUY", "LONG"):
            return TradeSide.BUY
        if cleaned in ("SELL", "SHORT"):
            return TradeSide.SELL
    raise OkxSizingInvalidPlanError(f"Sens d'ordre invalide : {side!r} ('BUY' ou 'SELL' attendu).")


def _resolve_order_type(order_type: OkxOrderSizingType | str) -> OkxOrderSizingType:
    if isinstance(order_type, OkxOrderSizingType):
        return order_type
    if isinstance(order_type, str):
        cleaned = order_type.strip().upper()
        try:
            return OkxOrderSizingType(cleaned)
        except ValueError as exc:
            raise OkxSizingError(
                f"Type d'ordre OKX invalide : {order_type!r} ('LIMIT' ou 'MARKET' attendu)."
            ) from exc
    raise OkxSizingError(
        f"Type d'ordre OKX invalide ({type(order_type).__name__}) : 'LIMIT' ou 'MARKET' attendu."
    )


# ==============================================================================
# Phase 5 — Génération et validation des identifiants client OKX
# ==============================================================================


def _to_base36(num: int) -> str:
    if num < 0:
        raise ValueError("Entier positif requis pour l'encodage base36.")
    if num == 0:
        return "0"
    chars: list[str] = []
    val = num
    while val > 0:
        val, rem = divmod(val, 36)
        chars.append(_BASE36_ALPHABET[rem])
    chars.reverse()
    return "".join(chars)


def validate_okx_client_id(
    client_id: str,
    *,
    field_name: str = "clOrdId",
) -> str:
    """
    Valide strictement un identifiant client OKX (`clOrdId` ou `attachAlgoClOrdId`) :
    - Chaîne de caractères (`str`) non vide
    - Longueur comprise entre 1 et 32 caractères inclus
    - Uniquement alphanumérique ASCII `[A-Za-z0-9]` (aucun tiret `-`, underscore `_`, espace ou accent)
    """
    if not isinstance(client_id, str):
        raise OkxClientIdError(
            f"'{field_name}' doit être une chaîne de caractères (reçu : {type(client_id).__name__})."
        )
    if not (_OKX_CLIENT_ID_MIN_LEN <= len(client_id) <= _OKX_CLIENT_ID_MAX_LEN):
        raise OkxClientIdError(
            f"Longueur invalide pour '{field_name}' ({len(client_id)} car.) : "
            f"attendu entre {_OKX_CLIENT_ID_MIN_LEN} et {_OKX_CLIENT_ID_MAX_LEN} caractères."
        )
    if _OKX_CLIENT_ID_PATTERN.fullmatch(client_id) is None:
        raise OkxClientIdError(
            f"Format invalide pour '{field_name}' ({client_id!r}) : seuls les caractères "
            f"alphanumériques ASCII [A-Za-z0-9] sont autorisés par OKX (sans '-' ni '_')."
        )
    return client_id


@dataclass(frozen=True, slots=True)
class OkxClientOrderIds:
    """Paire validée et unique d'identifiants client OKX pour un ordre et son algo SL/TP attaché."""

    cl_ord_id: str
    attach_algo_cl_ord_id: str
    client_trade_uid: str | None = None

    def __post_init__(self) -> None:
        validate_okx_client_id(self.cl_ord_id, field_name="clOrdId")
        validate_okx_client_id(self.attach_algo_cl_ord_id, field_name="attachAlgoClOrdId")
        if self.cl_ord_id == self.attach_algo_cl_ord_id:
            raise OkxClientIdError(
                f"Collision interdite entre clOrdId et attachAlgoClOrdId : '{self.cl_ord_id}'."
            )


class OkxClientIdGenerator:
    """
    Générateur thread-safe d'identifiants `clOrdId` et `attachAlgoClOrdId` conformes OKX V5.

    Format (32 caractères `[A-Za-z0-9]`) :
    `<prefix:1..8><ts_us_b36><seq_b36><entropy_hex>` tronqué/complété exactement à `length` (défaut 32),
    avec registre interne anti-collision garantissant l'unicité stricte dans le périmètre de l'instance.
    """

    def __init__(
        self,
        *,
        entry_prefix: str = "stkE",
        algo_prefix: str = "stkA",
        length: int = 32,
    ) -> None:
        validate_okx_client_id(entry_prefix, field_name="entry_prefix")
        validate_okx_client_id(algo_prefix, field_name="algo_prefix")
        if len(entry_prefix) > 8 or len(algo_prefix) > 8:
            raise OkxClientIdError("Les préfixes d'identifiants OKX ne doivent pas dépasser 8 caractères.")
        if entry_prefix == algo_prefix:
            raise OkxClientIdError("entry_prefix et algo_prefix doivent être distincts.")
        if not (16 <= length <= _OKX_CLIENT_ID_MAX_LEN):
            raise OkxClientIdError(
                f"La longueur cible d'un identifiant généré doit être entre 16 et 32 (reçu : {length})."
            )

        self._entry_prefix = entry_prefix
        self._algo_prefix = algo_prefix
        self._length = length
        self._lock = threading.Lock()
        self._counter = 0
        self._issued_ids: set[str] = set()

    @property
    def issued_count(self) -> int:
        with self._lock:
            return len(self._issued_ids)

    def register_custom_id(self, client_id: str, *, field_name: str = "clOrdId") -> str:
        """Valide et enregistre un identifiant fourni manuellement en refusant tout doublon."""
        validated = validate_okx_client_id(client_id, field_name=field_name)
        with self._lock:
            if validated in self._issued_ids:
                raise OkxClientIdError(
                    f"Identifiant '{field_name}' déjà utilisé dans le périmètre courant : '{validated}'."
                )
            self._issued_ids.add(validated)
        return validated

    def _mint_single(self, prefix: str) -> str:
        with self._lock:
            for _ in range(16):
                self._counter += 1
                ts_us = time.time_ns() // 1_000
                ts_part = _to_base36(ts_us)[-10:]
                seq_part = _to_base36(self._counter % (36**4)).rjust(4, "0")
                header = f"{prefix}{ts_part}{seq_part}"
                remaining = self._length - len(header)
                if remaining <= 0:
                    candidate = header[: self._length]
                else:
                    entropy = secrets.token_hex((remaining + 1) // 2)[:remaining]
                    candidate = f"{header}{entropy}"

                validate_okx_client_id(candidate)
                if candidate not in self._issued_ids:
                    self._issued_ids.add(candidate)
                    return candidate
            raise OkxClientIdError("Impossible de générer un identifiant OKX unique après 16 tentatives.")

    def generate_cl_ord_id(self) -> str:
        """Génère un `clOrdId` unique et conforme `[A-Za-z0-9]{1,32}`."""
        return self._mint_single(self._entry_prefix)

    def generate_attach_algo_cl_ord_id(self) -> str:
        """Génère un `attachAlgoClOrdId` unique et conforme `[A-Za-z0-9]{1,32}`."""
        return self._mint_single(self._algo_prefix)

    def generate_pair(self, *, client_trade_uid: str | None = None) -> OkxClientOrderIds:
        """Génère atomiquement une paire `(clOrdId, attachAlgoClOrdId)` garantie distincte et unique."""
        cl_ord_id = self.generate_cl_ord_id()
        attach_algo_cl_ord_id = self.generate_attach_algo_cl_ord_id()
        return OkxClientOrderIds(
            cl_ord_id=cl_ord_id,
            attach_algo_cl_ord_id=attach_algo_cl_ord_id,
            client_trade_uid=client_trade_uid,
        )


_DEFAULT_ID_GENERATOR = OkxClientIdGenerator()


def generate_okx_cl_ord_id() -> str:
    """Génère un `clOrdId` unique via le générateur par défaut du module."""
    return _DEFAULT_ID_GENERATOR.generate_cl_ord_id()


def generate_okx_attach_algo_cl_ord_id() -> str:
    """Génère un `attachAlgoClOrdId` unique via le générateur par défaut du module."""
    return _DEFAULT_ID_GENERATOR.generate_attach_algo_cl_ord_id()


# ==============================================================================
# Modèle de résultat immuable du dimensionnement OKX SWAP
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxSizingResult:
    """
    Résultat complet, immuable et 100 % `Decimal` du dimensionnement d'un ordre OKX SWAP.
    Aucun attribut numérique n'utilise `float`.
    """

    inst_id: str
    side: TradeSide
    order_type: OkxOrderSizingType

    # Quantités (contrats OKX & actif de base)
    contracts: Decimal
    contracts_str: str
    authorized_base_quantity: Decimal
    effective_base_quantity: Decimal
    truncated_base_quantity: Decimal

    # Levier
    requested_leverage: Decimal
    effective_leverage: Decimal
    effective_leverage_str: str
    instrument_max_leverage: Decimal | None

    # Prix bruts & normalisés sur tickSz
    raw_entry_price: Decimal
    raw_stop_loss: Decimal
    raw_take_profit: Decimal
    normalized_entry_price: Decimal
    normalized_stop_loss: Decimal
    normalized_take_profit: Decimal
    entry_price_str: str
    stop_loss_str: str
    take_profit_str: str

    # Métriques unitaires & R:R post-normalisation
    raw_risk_per_unit: Decimal
    normalized_risk_per_unit: Decimal
    normalized_reward_per_unit: Decimal
    normalized_reward_risk_ratio: Decimal

    # Exposition, marge et risque monétaire recalculés (en quote_ccy et settle_ccy)
    quote_ccy: str
    settle_ccy: str
    planned_monetary_risk: Decimal
    effective_monetary_risk: Decimal
    effective_monetary_reward: Decimal
    effective_notional_quote: Decimal
    required_margin_quote: Decimal
    effective_settlement_risk: Decimal

    # Identifiants client OKX V5 validés
    cl_ord_id: str
    attach_algo_cl_ord_id: str
    client_trade_uid: str | None = None


# ==============================================================================
# Phase 3 & 4 — Adaptateur principal OkxRiskSizingAdapter
# ==============================================================================


class OkxRiskSizingAdapter:
    """
    Adaptateur pur et hors ligne convertissant un plan de risque Stark en paramètres
    d'ordre OKX SWAP mathématiquement exacts et conservateurs.
    """

    def __init__(
        self,
        *,
        price_policy: PriceNormalizationPolicy = DEFAULT_CONSERVATIVE_PRICE_POLICY,
        leverage_policy: LeveragePolicy = LeveragePolicy.REJECT,
        require_limits_metadata: bool = True,
        require_live_instrument: bool = True,
        id_generator: OkxClientIdGenerator | None = None,
    ) -> None:
        self._price_policy = price_policy
        self._leverage_policy = leverage_policy
        self._require_limits_metadata = require_limits_metadata
        self._require_live_instrument = require_live_instrument
        self._id_generator = id_generator if id_generator is not None else OkxClientIdGenerator()

    @property
    def price_policy(self) -> PriceNormalizationPolicy:
        return self._price_policy

    @property
    def leverage_policy(self) -> LeveragePolicy:
        return self._leverage_policy

    @property
    def id_generator(self) -> OkxClientIdGenerator:
        return self._id_generator

    def size_order(
        self,
        *,
        instrument: OkxSwapInstrument,
        side: TradeSide | str,
        authorized_base_quantity: Decimal | str | int,
        entry_price: Decimal | str | int,
        stop_loss: Decimal | str | int,
        take_profit: Decimal | str | int,
        requested_leverage: Decimal | str | int,
        order_type: OkxOrderSizingType | str = OkxOrderSizingType.LIMIT,
        planned_monetary_risk: Decimal | str | int | None = None,
        max_margin_quote: Decimal | str | int | None = None,
        min_reward_risk_ratio: Decimal | str | int | None = None,
        reference_price: Decimal | str | int | None = None,
        cl_ord_id: str | None = None,
        attach_algo_cl_ord_id: str | None = None,
        client_trade_uid: str | None = None,
    ) -> OkxSizingResult:
        """
        Dimensionne et valide un ordre OKX SWAP à partir d'entrées strictement `Decimal | str | int`
        (tout `float` passé ici lève immédiatement `OkxSizingFloatError`).
        """
        if not isinstance(instrument, OkxSwapInstrument):
            raise OkxInvalidInstrumentError(
                f"OkxSwapInstrument attendu (reçu : {type(instrument).__name__})."
            )
        ensure_instrument_tradable(instrument, require_live=self._require_live_instrument)

        resolved_side = _resolve_trade_side(side)
        resolved_order_type = _resolve_order_type(order_type)

        auth_base_qty = _parse_sizing_positive_decimal(
            authorized_base_quantity,
            "authorized_base_quantity",
        )
        raw_entry = _parse_sizing_positive_decimal(entry_price, "entry_price")
        raw_sl = _parse_sizing_positive_decimal(stop_loss, "stop_loss")
        raw_tp = _parse_sizing_positive_decimal(take_profit, "take_profit")
        req_lev = _parse_sizing_decimal(requested_leverage, "requested_leverage")

        explicit_planned_risk: Decimal | None = None
        if planned_monetary_risk is not None:
            explicit_planned_risk = _parse_sizing_positive_decimal(
                planned_monetary_risk,
                "planned_monetary_risk",
            )

        explicit_max_margin: Decimal | None = None
        if max_margin_quote is not None:
            explicit_max_margin = _parse_sizing_positive_decimal(
                max_margin_quote,
                "max_margin_quote",
            )

        min_rr_dec: Decimal | None = None
        if min_reward_risk_ratio is not None:
            min_rr_dec = _parse_sizing_positive_decimal(
                min_reward_risk_ratio,
                "min_reward_risk_ratio",
            )

        explicit_ref_px: Decimal | None = None
        if reference_price is not None:
            explicit_ref_px = _parse_sizing_positive_decimal(
                reference_price,
                "reference_price",
            )

        # ------------------------------------------------------------------
        # 1. Validation géométrique initiale du TradePlan (avant arrondi)
        # ------------------------------------------------------------------
        with localcontext() as ctx:
            ctx.prec = 50
            if resolved_side == TradeSide.BUY:
                raw_unit_risk = raw_entry - raw_sl
                raw_unit_reward = raw_tp - raw_entry
            else:
                raw_unit_risk = raw_sl - raw_entry
                raw_unit_reward = raw_entry - raw_tp

        if raw_unit_risk <= Decimal("0"):
            raise OkxSizingInvalidPlanError(
                f"Géométrie SL invalide sur '{instrument.inst_id}' ({resolved_side.value}) : "
                f"entry={raw_entry}, stop_loss={raw_sl}."
            )
        if raw_unit_reward <= Decimal("0"):
            raise OkxSizingInvalidPlanError(
                f"Géométrie TP invalide sur '{instrument.inst_id}' ({resolved_side.value}) : "
                f"entry={raw_entry}, take_profit={raw_tp}."
            )

        # ------------------------------------------------------------------
        # 2. Contrôle du levier par rapport au maximum de l'instrument
        # ------------------------------------------------------------------
        if req_lev < Decimal("1"):
            raise OkxLeverageExceededError(
                f"Le levier demandé ({req_lev}) doit être supérieur ou égal à 1 sur '{instrument.inst_id}'."
            )

        if instrument.lever is None:
            if self._require_limits_metadata:
                raise OkxInvalidInstrumentError(
                    f"Métadonnée 'lever' absente sur '{instrument.inst_id}' : impossible de vérifier le levier maximal."
                )
            effective_lev = req_lev
        elif req_lev > instrument.lever:
            if self._leverage_policy == LeveragePolicy.REJECT:
                raise OkxLeverageExceededError(
                    f"Le levier demandé ({req_lev}) dépasse le levier maximal autorisé ({instrument.lever}) "
                    f"par l'instrument '{instrument.inst_id}'."
                )
            # Mode explicite CAP_WITHOUT_RISK_CHANGE : autorisé uniquement si une borne de marge
            # permet de prouver que le plafonnement ne viole pas le capital sans altérer la taille/risque.
            if explicit_max_margin is None:
                raise OkxLeverageExceededError(
                    f"Impossible de plafonner le levier ({req_lev} -> {instrument.lever}) sur '{instrument.inst_id}' "
                    f"sans 'max_margin_quote' explicite pour garantir l'absence de modification du risque."
                )
            effective_lev = instrument.lever
        else:
            effective_lev = req_lev

        # ------------------------------------------------------------------
        # 3. Normalisation conservatrice des prix sur `tickSz`
        # ------------------------------------------------------------------
        side_rule = self._price_policy.rule_for_side(resolved_side)
        norm_entry = normalize_price_to_tick(
            instrument,
            raw_entry,
            mode=side_rule.entry_mode,
            require_live=self._require_live_instrument,
        )
        norm_sl = normalize_price_to_tick(
            instrument,
            raw_sl,
            mode=side_rule.stop_loss_mode,
            require_live=self._require_live_instrument,
        )
        norm_tp = normalize_price_to_tick(
            instrument,
            raw_tp,
            mode=side_rule.take_profit_mode,
            require_live=self._require_live_instrument,
        )

        with localcontext() as ctx:
            ctx.prec = 50
            if resolved_side == TradeSide.BUY:
                norm_unit_risk = norm_entry - norm_sl
                norm_unit_reward = norm_tp - norm_entry
            else:
                norm_unit_risk = norm_sl - norm_entry
                norm_unit_reward = norm_entry - norm_tp

            if norm_unit_risk <= Decimal("0"):
                raise OkxSizingInvalidPlanError(
                    f"Plan invalide après normalisation tickSz ({instrument.tick_sz}) sur '{instrument.inst_id}' "
                    f"({resolved_side.value}) : entry normalisée ({norm_entry}) et SL normalisé ({norm_sl}) "
                    f"se chevauchent ou s'inversent."
                )
            if norm_unit_reward <= Decimal("0"):
                raise OkxSizingInvalidPlanError(
                    f"Plan invalide après normalisation tickSz ({instrument.tick_sz}) sur '{instrument.inst_id}' "
                    f"({resolved_side.value}) : entry normalisée ({norm_entry}) et TP normalisé ({norm_tp}) "
                    f"se chevauchent ou s'inversent."
                )

            if norm_unit_risk > raw_unit_risk:
                raise OkxRiskDegradationError(
                    f"La normalisation sur tickSz ({instrument.tick_sz}) dégrade le risque unitaire "
                    f"({raw_unit_risk} -> {norm_unit_risk}) sur '{instrument.inst_id}'."
                )

            norm_rr_ratio = norm_unit_reward / norm_unit_risk
            if min_rr_dec is not None and norm_rr_ratio < min_rr_dec:
                raise OkxSizingInvalidPlanError(
                    f"Ratio Reward/Risk dégradé sous le seuil minimal après normalisation tickSz "
                    f"({norm_rr_ratio} < {min_rr_dec}) sur '{instrument.inst_id}'."
                )

        # ------------------------------------------------------------------
        # 4. Conversion quantité base -> contrats (LotRoundingMode.DOWN)
        #    + contrôle minSz et maxLmtSz / maxMktSz
        # ------------------------------------------------------------------
        if instrument.is_base_valued_contract:
            contracts = base_quantity_to_contracts(
                instrument,
                auth_base_qty,
                rounding=LotRoundingMode.DOWN,
                require_live=self._require_live_instrument,
            )
            effective_base_qty = contracts_to_base_quantity(
                instrument,
                contracts,
                validate_contracts=True,
                require_live=self._require_live_instrument,
            )
        elif instrument.is_quote_valued_contract:
            # Pour un contrat inverse (ex. BTC-USD-SWAP, ctVal=100 USD), si aucun reference_price
            # explicite n'est imposé, on utilise min(raw_entry, norm_entry) pour la conversion en contrats
            # afin qu'un arrondi d'entrée à la hausse (SELL) ne puisse jamais gonfler le nombre de contrats,
            # puis on évalue la quantité base réelle au prix de référence d'exécution avec ROUND_DOWN.
            conv_ref_px = explicit_ref_px if explicit_ref_px is not None else min(raw_entry, norm_entry)
            eval_ref_px = explicit_ref_px if explicit_ref_px is not None else norm_entry

            contracts = base_quantity_to_contracts(
                instrument,
                auth_base_qty,
                reference_price=conv_ref_px,
                rounding=LotRoundingMode.DOWN,
                require_live=self._require_live_instrument,
            )
            with localcontext() as ctx:
                ctx.prec = 50
                unit_val = instrument.ct_val * instrument.ct_mult
                exact_base = (contracts * unit_val) / eval_ref_px
                quant_base = exact_base.quantize(_INVERSE_BASE_QUANT, rounding=ROUND_DOWN)
                effective_base_qty = quant_base.normalize() if quant_base != Decimal("0") else Decimal("0")
            if effective_base_qty <= Decimal("0"):
                raise OkxQuantityError(
                    f"Quantité base effective nulle après conversion inverse sur '{instrument.inst_id}'."
                )
        else:
            raise OkxInstrumentConversionError(
                f"Convention ctValCcy='{instrument.ct_val_ccy}' non supportée sur '{instrument.inst_id}'."
            )

        # Validation maxLmtSz ou maxMktSz selon le type d'ordre
        validate_max_size(
            instrument,
            contracts,
            order_type=resolved_order_type,
            require_limit_defined=self._require_limits_metadata,
        )

        # ------------------------------------------------------------------
        # 5. Recalcul de l'exposition, de la marge et du risque réel
        # ------------------------------------------------------------------
        with localcontext() as ctx:
            ctx.prec = 50
            if effective_base_qty > auth_base_qty:
                raise OkxRiskDegradationError(
                    f"Violation d'invariant : la quantité réelle après conversion ({effective_base_qty}) "
                    f"dépasse la quantité initialement autorisée ({auth_base_qty}) sur '{instrument.inst_id}'."
                )

            truncated_base_qty = auth_base_qty - effective_base_qty
            if truncated_base_qty == Decimal("0"):
                truncated_base_qty = Decimal("0")
            else:
                truncated_base_qty = truncated_base_qty.normalize()

            computed_planned_risk = auth_base_qty * raw_unit_risk
            max_allowed_risk = (
                explicit_planned_risk
                if explicit_planned_risk is not None
                else computed_planned_risk
            )

            effective_monetary_risk = effective_base_qty * norm_unit_risk
            effective_monetary_reward = effective_base_qty * norm_unit_reward

            if effective_monetary_risk > max_allowed_risk:
                raise OkxRiskDegradationError(
                    f"Le risque monétaire effectif ({effective_monetary_risk} {instrument.quote_ccy}) "
                    f"dépasse le risque maximal prévu ({max_allowed_risk} {instrument.quote_ccy}) "
                    f"sur '{instrument.inst_id}'."
                )

            if instrument.is_base_valued_contract:
                effective_notional_quote = effective_base_qty * norm_entry
            else:
                effective_notional_quote = contracts * instrument.ct_val * instrument.ct_mult

            required_margin_quote = effective_notional_quote / effective_lev

            if explicit_max_margin is not None and required_margin_quote > explicit_max_margin:
                if req_lev > (instrument.lever or req_lev):
                    raise OkxLeverageExceededError(
                        f"Le plafonnement du levier ({req_lev} -> {effective_lev}) sur '{instrument.inst_id}' "
                        f"porte la marge requise ({required_margin_quote}) au-delà du plafond autorisé ({explicit_max_margin})."
                    )
                raise OkxRiskDegradationError(
                    f"La marge requise ({required_margin_quote} {instrument.quote_ccy}) dépasse "
                    f"la marge maximale autorisée ({explicit_max_margin} {instrument.quote_ccy}) "
                    f"sur '{instrument.inst_id}'."
                )

            # Risque exprimé dans la devise de règlement (`settle_ccy`) :
            # - Contrat linéaire (settle_ccy == quote_ccy) : identique au risque en quote_ccy
            # - Contrat inverse (settle_ccy == base_ccy, ctValCcy == quote_ccy) : N * |1/entry - 1/sl|
            if instrument.settle_ccy == instrument.quote_ccy:
                effective_settlement_risk = effective_monetary_risk
            elif instrument.settle_ccy == instrument.base_ccy and instrument.is_quote_valued_contract:
                effective_settlement_risk = (effective_notional_quote * norm_unit_risk) / (
                    norm_entry * norm_sl
                )
            else:
                effective_settlement_risk = effective_monetary_risk

        # ------------------------------------------------------------------
        # 6. Identifiants client OKX conformes (1..32 alphanumériques ASCII)
        # ------------------------------------------------------------------
        if cl_ord_id is not None or attach_algo_cl_ord_id is not None:
            resolved_cl_ord_id = (
                self._id_generator.register_custom_id(cl_ord_id, field_name="clOrdId")
                if cl_ord_id is not None
                else self._id_generator.generate_cl_ord_id()
            )
            resolved_algo_cl_ord_id = (
                self._id_generator.register_custom_id(
                    attach_algo_cl_ord_id,
                    field_name="attachAlgoClOrdId",
                )
                if attach_algo_cl_ord_id is not None
                else self._id_generator.generate_attach_algo_cl_ord_id()
            )
            ids = OkxClientOrderIds(
                cl_ord_id=resolved_cl_ord_id,
                attach_algo_cl_ord_id=resolved_algo_cl_ord_id,
                client_trade_uid=client_trade_uid,
            )
        else:
            ids = self._id_generator.generate_pair(client_trade_uid=client_trade_uid)

        return OkxSizingResult(
            inst_id=instrument.inst_id,
            side=resolved_side,
            order_type=resolved_order_type,
            contracts=contracts,
            contracts_str=format_okx_decimal(contracts),
            authorized_base_quantity=auth_base_qty,
            effective_base_quantity=effective_base_qty,
            truncated_base_quantity=truncated_base_qty,
            requested_leverage=req_lev,
            effective_leverage=effective_lev,
            effective_leverage_str=format_okx_decimal(effective_lev),
            instrument_max_leverage=instrument.lever,
            raw_entry_price=raw_entry,
            raw_stop_loss=raw_sl,
            raw_take_profit=raw_tp,
            normalized_entry_price=norm_entry,
            normalized_stop_loss=norm_sl,
            normalized_take_profit=norm_tp,
            entry_price_str=format_okx_decimal(norm_entry),
            stop_loss_str=format_okx_decimal(norm_sl),
            take_profit_str=format_okx_decimal(norm_tp),
            raw_risk_per_unit=raw_unit_risk,
            normalized_risk_per_unit=norm_unit_risk,
            normalized_reward_per_unit=norm_unit_reward,
            normalized_reward_risk_ratio=norm_rr_ratio,
            quote_ccy=instrument.quote_ccy,
            settle_ccy=instrument.settle_ccy,
            planned_monetary_risk=max_allowed_risk,
            effective_monetary_risk=effective_monetary_risk,
            effective_monetary_reward=effective_monetary_reward,
            effective_notional_quote=effective_notional_quote,
            required_margin_quote=required_margin_quote,
            effective_settlement_risk=effective_settlement_risk,
            cl_ord_id=ids.cl_ord_id,
            attach_algo_cl_ord_id=ids.attach_algo_cl_ord_id,
            client_trade_uid=ids.client_trade_uid,
        )

    def adapt_risk_manager_output(
        self,
        *,
        risk_manager_quantity: Decimal | str | int | float,
        applied_leverage: int | Decimal | str,
        trade_plan: TradePlan,
        instrument: OkxSwapInstrument,
        order_type: OkxOrderSizingType | str = OkxOrderSizingType.LIMIT,
        planned_monetary_risk: Decimal | str | int | None = None,
        max_margin_quote: Decimal | str | int | None = None,
        min_reward_risk_ratio: Decimal | str | int | None = None,
        reference_price: Decimal | str | int | None = None,
        cl_ord_id: str | None = None,
        attach_algo_cl_ord_id: str | None = None,
        client_trade_uid: str | None = None,
    ) -> OkxSizingResult:
        """
        Point d'entrée dédié recevant directement la sortie `(quantity, applied_leverage)`
        de `RiskManager.calculate_quantity(...)`, le `TradePlan` Stark et `OkxSwapInstrument`.

        Convertit proprement les attributs numériques de `TradePlan` et `risk_manager_quantity`
        en `Decimal` exacts à la frontière, vérifie la cohérence interne de `trade_plan.risk_per_unit`,
        puis exécute l'intégralité du dimensionnement et du contrôle de risque en `Decimal`.
        """
        if not isinstance(trade_plan, TradePlan):
            raise OkxSizingInvalidPlanError(
                f"Instance TradePlan attendue (reçu : {type(trade_plan).__name__})."
            )
        if isinstance(applied_leverage, float):
            raise OkxSizingFloatError(
                f"Type 'float' interdit pour 'applied_leverage' ({applied_leverage!r}) : int, str ou Decimal attendu."
            )

        qty_dec = _convert_legacy_boundary_number(risk_manager_quantity, "risk_manager_quantity")
        entry_dec = _convert_legacy_boundary_number(trade_plan.entry_price, "trade_plan.entry_price")
        sl_dec = _convert_legacy_boundary_number(trade_plan.stop_loss, "trade_plan.stop_loss")
        tp_dec = _convert_legacy_boundary_number(trade_plan.take_profit, "trade_plan.take_profit")
        declared_risk_dec = _convert_legacy_boundary_number(
            trade_plan.risk_per_unit,
            "trade_plan.risk_per_unit",
        )
        declared_rr_dec = _convert_legacy_boundary_number(
            trade_plan.reward_risk_ratio,
            "trade_plan.reward_risk_ratio",
        )
        if declared_rr_dec <= Decimal("0"):
            raise OkxSizingInvalidPlanError("trade_plan.reward_risk_ratio doit être strictement positif.")

        resolved_side = _resolve_trade_side(trade_plan.side)
        with localcontext() as ctx:
            ctx.prec = 50
            geom_risk = (
                (entry_dec - sl_dec)
                if resolved_side == TradeSide.BUY
                else (sl_dec - entry_dec)
            )
            if geom_risk <= Decimal("0"):
                raise OkxSizingInvalidPlanError(
                    f"Géométrie SL incohérente dans TradePlan ({resolved_side.value}) : "
                    f"entry={entry_dec}, stop_loss={sl_dec}."
                )
            # Vérification de cohérence entre risk_per_unit déclaré et |entry - stop_loss|
            # (tolérance stricte 1e-9 relative aux artefacts de représentation de TradePlan)
            diff = abs(declared_risk_dec - geom_risk)
            tol = geom_risk * Decimal("0.000000001")
            if diff > tol:
                raise OkxSizingInvalidPlanError(
                    f"Incohérence dans TradePlan : risk_per_unit déclaré ({declared_risk_dec}) "
                    f"ne correspond pas à la distance |entry - stop_loss| ({geom_risk})."
                )

            inferred_planned_risk = (
                _parse_sizing_positive_decimal(planned_monetary_risk, "planned_monetary_risk")
                if planned_monetary_risk is not None
                else (qty_dec * min(declared_risk_dec, geom_risk))
            )

        return self.size_order(
            instrument=instrument,
            side=resolved_side,
            authorized_base_quantity=qty_dec,
            entry_price=entry_dec,
            stop_loss=sl_dec,
            take_profit=tp_dec,
            requested_leverage=applied_leverage,
            order_type=order_type,
            planned_monetary_risk=inferred_planned_risk,
            max_margin_quote=max_margin_quote,
            min_reward_risk_ratio=min_reward_risk_ratio,
            reference_price=reference_price,
            cl_ord_id=cl_ord_id,
            attach_algo_cl_ord_id=attach_algo_cl_ord_id,
            client_trade_uid=client_trade_uid,
        )
