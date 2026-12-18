"""
market/okx_instruments.py

Modèle typé, cache mémoire et normalisation mathématique exacte en `Decimal`
des instruments OKX V5 SWAP (Lot OKX B2.1).

Principes fondamentaux :
- Zéro `float` : toute valeur financière ou numérique issue d'OKX ou fournie par
  l'appelant doit être un `Decimal`, `str` ou `int` (les `float` et `bool` sont
  explicitement rejetés pour interdire toute imprécision binaire IEEE-754).
- Prise en compte explicite de la convention réelle du contrat (`ctVal`, `ctValCcy`,
  `ctMult`, `settleCcy`, `uly`) :
  * Contrat libellé en actif de base (`ctValCcy == base_ccy`, ex. `BTC-USDT-SWAP` :
    `ctVal=0.01 BTC`) : `1 contrat = ctVal * ctMult` unités de `base_ccy`.
  * Contrat libellé en devise de cotation (`ctValCcy == quote_ccy`, ex. `BTC-USD-SWAP` :
    `ctVal=100 USD`) : conversion uniquement si `reference_price` (`> 0`) est fourni
    sans ambiguïté ; sinon erreur explicite.
  * Toute autre convention ambiguë lève `OkxInstrumentConversionError`.
- Séparation stricte des opérations : conversion base -> contrats, normalisation `lotSz`,
  validation `minSz`, conversion contrats -> base, validation et normalisation de prix `tickSz`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import (
     ROUND_CEILING,
    ROUND_DOWN,
    ROUND_FLOOR,
    ROUND_HALF_UP,
    Decimal,
    InvalidOperation,
    localcontext,
)
from enum import Enum
import logging
from typing import Any, Iterable, Mapping

from market.okx_futures_gateway import OkxGatewayError

logger = logging.getLogger(__name__)


# ==============================================================================
# Exceptions spécialisées B2.1 (héritant de OkxGatewayError)
# ==============================================================================


class OkxInstrumentError(OkxGatewayError):
    """Erreur de base liée aux métadonnées ou conversions d'instruments OKX SWAP."""


class OkxInvalidInstrumentError(OkxInstrumentError, ValueError):
    """Métadonnées d'instrument OKX SWAP absentes, incohérentes ou invalides."""


class OkxInstrumentNotFoundError(OkxInstrumentError, KeyError):
    """Instrument OKX SWAP introuvable dans le cache ou la réponse OKX."""


class OkxInstrumentUnavailableError(OkxInstrumentError):
    """Instrument OKX SWAP non disponible au trading (`state != 'live'`)."""


class OkxInstrumentConversionError(OkxInstrumentError, ValueError):
    """Conversion base <-> contrats impossible ou ambiguë (ex. prix de référence requis)."""


class OkxQuantityError(OkxInstrumentError, ValueError):
    """Quantité ou nombre de contrats invalide."""


class OkxMinSizeError(OkxQuantityError):
    """Quantité normalisée inférieure au minimum autorisé (`minSz`) par l'instrument."""


class OkxMaxSizeError(OkxQuantityError):
    """Quantité en contrats supérieure au maximum autorisé (`maxLmtSz` ou `maxMktSz`) par l'instrument."""


class OkxLeverageError(OkxInstrumentError, ValueError):
    """Levier invalide ou supérieur au maximum autorisé (`lever`) par l'instrument."""


class OkxPriceError(OkxInstrumentError, ValueError):
    """Prix invalide ou non conforme au pas de cotation (`tickSz`)."""


# ==============================================================================
# Modes d'arrondi et types d'ordres explicites (Quantités & Prix)
# ==============================================================================


class OkxOrderSizingType(str, Enum):
    """Type d'ordre OKX déterminant le plafond de taille applicable (`maxLmtSz` vs `maxMktSz`)."""

    LIMIT = "LIMIT"
    MARKET = "MARKET"


class PriceRoundingMode(str, Enum):
    """Mode d'arrondi explicite pour la normalisation d'un prix sur `tickSz`."""

    EXACT = "EXACT"      # Exige que le prix soit déjà un multiple exact de tickSz
    DOWN = "DOWN"        # Arrondi inférieur au multiple de tickSz (vers 0 / plancher positif)
    UP = "UP"            # Arrondi supérieur au multiple de tickSz (plafond)
    NEAREST = "NEAREST"  # Arrondi au tick le plus proche (ROUND_HALF_UP)


class LotRoundingMode(str, Enum):
    """Mode d'arrondi explicite pour la normalisation d'un nombre de contrats sur `lotSz`."""

    DOWN = "DOWN"        # Par défaut : ne dépasse jamais le risque / capital autorisé
    EXACT = "EXACT"      # Exige un multiple exact de lotSz
    NEAREST = "NEAREST"  # Arrondi au lot le plus proche (ROUND_HALF_UP)
    UP = "UP"            # Arrondi au lot supérieur (ROUND_CEILING)


# ==============================================================================
# Validation Decimal stricte (interdiction totale de float)
# ==============================================================================


def parse_strict_decimal(
    value: Decimal | str | int,
    field_name: str,
    *,
    error_cls: type[Exception] = OkxInvalidInstrumentError,
) -> Decimal:
    """
    Convertit `value` en `Decimal` exact en refusant explicitement tout `float`, `bool`,
    `None`, `NaN` ou `Infinity`.
    """
    if value is None or isinstance(value, bool):
        raise error_cls(f"Champ numérique '{field_name}' manquant ou booléen invalide : {value!r}")
    if isinstance(value, float):
        raise error_cls(
            f"Type 'float' interdit pour '{field_name}' ({value!r}) : utiliser exclusivement Decimal, str ou int."
        )
    if isinstance(value, Decimal):
        dec = value
    elif isinstance(value, int):
        dec = Decimal(value)
    elif isinstance(value, str):
        cleaned = value.strip()
        if not cleaned:
            raise error_cls(f"Champ numérique '{field_name}' vide.")
        try:
            dec = Decimal(cleaned)
        except InvalidOperation as exc:
            raise error_cls(f"Valeur Decimal invalide pour '{field_name}' : {value!r}") from exc
    else:
        raise error_cls(
            f"Type non supporté pour '{field_name}' ({type(value).__name__}) : Decimal, str ou int attendu."
        )

    if not dec.is_finite():
        raise error_cls(f"Valeur non finie (NaN/Inf) interdite pour '{field_name}' : {value!r}")
    return dec


def parse_positive_decimal(
    value: Decimal | str | int,
    field_name: str,
    *,
    error_cls: type[Exception] = OkxInvalidInstrumentError,
) -> Decimal:
    """Convertit `value` en `Decimal` fini et vérifie qu'il est strictement positif (`> 0`)."""
    dec = parse_strict_decimal(value, field_name, error_cls=error_cls)
    if dec <= Decimal("0"):
        raise error_cls(f"Le champ '{field_name}' doit être strictement positif (reçu : {dec}).")
    return dec


def parse_optional_positive_decimal(
    value: Decimal | str | int | None,
    field_name: str,
    *,
    error_cls: type[Exception] = OkxInvalidInstrumentError,
) -> Decimal | None:
    """
    Convertit un champ optionnel OKX en `Decimal` strictement positif (`> 0`) lorsqu'il est renseigné.
    Retourne `None` uniquement si `value` est `None` ou une chaîne vide/espaces,
    et rejette explicitement tout `float`, `bool`, `NaN`, `Inf` ou valeur `<= 0`.
    """
    if value is None:
        return None
    if isinstance(value, str) and not value.strip():
        return None
    return parse_positive_decimal(value, field_name, error_cls=error_cls)


def _extract_base_quote_from_pair(pair_str: str) -> tuple[str, str] | None:
    parts = [p.strip().upper() for p in pair_str.split("-") if p.strip()]
    if len(parts) >= 2 and parts[0] and parts[1]:
        return parts[0], parts[1]
    return None


# ==============================================================================
# Phase 3 — Modèle typé des métadonnées d'instrument OKX SWAP
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxSwapInstrument:
    """
    Représentation immuable et validée d'un instrument perpétuel OKX SWAP (`instType='SWAP'`).
    Toutes les grandeurs numériques sont stockées en `Decimal` exact.
    """

    inst_id: str
    uly: str
    base_ccy: str
    quote_ccy: str
    settle_ccy: str
    ct_val: Decimal
    ct_val_ccy: str
    ct_mult: Decimal
    lot_sz: Decimal
    min_sz: Decimal
    tick_sz: Decimal
    state: str
    ct_type: str = ""
    max_lmt_sz: Decimal | None = None
    max_mkt_sz: Decimal | None = None
    lever: Decimal | None = None

    def __post_init__(self) -> None:
        if not self.inst_id or not self.inst_id.strip():
            raise OkxInvalidInstrumentError("inst_id ne peut pas être vide.")
        if not self.base_ccy or not self.quote_ccy:
            raise OkxInvalidInstrumentError(
                f"Impossible de déterminer base_ccy/quote_ccy pour '{self.inst_id}'."
            )
        if not self.settle_ccy or not self.settle_ccy.strip():
            raise OkxInvalidInstrumentError(f"settleCcy manquant pour '{self.inst_id}'.")
        if not self.ct_val_ccy or not self.ct_val_ccy.strip():
            raise OkxInvalidInstrumentError(f"ctValCcy manquant pour '{self.inst_id}'.")
        if not self.state or not self.state.strip():
            raise OkxInvalidInstrumentError(f"state manquant pour '{self.inst_id}'.")

        for field_name, val in (
            ("ct_val", self.ct_val),
            ("ct_mult", self.ct_mult),
            ("lot_sz", self.lot_sz),
            ("min_sz", self.min_sz),
            ("tick_sz", self.tick_sz),
        ):
            if isinstance(val, bool) or not isinstance(val, Decimal) or not val.is_finite() or val <= Decimal("0"):
                raise OkxInvalidInstrumentError(
                    f"Champ '{field_name}' invalide sur '{self.inst_id}' : {val!r} (Decimal > 0 requis)."
                )

        # Validation des plafonds optionnels B2.4.1 (maxLmtSz, maxMktSz, lever)
        for max_field_name, max_val in (
            ("max_lmt_sz", self.max_lmt_sz),
            ("max_mkt_sz", self.max_mkt_sz),
        ):
            if max_val is not None:
                if (
                    isinstance(max_val, bool)
                    or not isinstance(max_val, Decimal)
                    or not max_val.is_finite()
                    or max_val <= Decimal("0")
                ):
                    raise OkxInvalidInstrumentError(
                        f"Champ '{max_field_name}' invalide sur '{self.inst_id}' : {max_val!r} (Decimal > 0 requis)."
                    )
                if max_val < self.min_sz:
                    raise OkxInvalidInstrumentError(
                        f"Incohérence sur '{self.inst_id}' : {max_field_name} ({max_val}) "
                        f"est inférieur à minSz ({self.min_sz})."
                    )

        if self.lever is not None:
            if (
                isinstance(self.lever, bool)
                or not isinstance(self.lever, Decimal)
                or not self.lever.is_finite()
                or self.lever < Decimal("1")
            ):
                raise OkxInvalidInstrumentError(
                    f"Champ 'lever' invalide sur '{self.inst_id}' : {self.lever!r} (Decimal >= 1 requis)."
                )

        # Vérifier la cohérence entre minSz et lotSz : minSz doit être >= lotSz (ou multiple de lotSz)
        with localcontext() as ctx:
            ctx.prec = 50
            rem = self.min_sz % self.lot_sz
            if rem != Decimal("0"):
                raise OkxInvalidInstrumentError(
                    f"Incohérence sur '{self.inst_id}' : minSz ({self.min_sz}) n'est pas un multiple exact de lotSz ({self.lot_sz})."
                )

    @property
    def is_live(self) -> bool:
        """Indique si l'instrument est actuellement ouvert au trading sur OKX (`state == 'live'`)."""
        return self.state == "live"

    @property
    def contract_unit_value(self) -> Decimal:
        """Valeur faciale effective d'un (1) contrat exprimée dans `ct_val_ccy` (`ctVal * ctMult`)."""
        with localcontext() as ctx:
            ctx.prec = 50
            return (self.ct_val * self.ct_mult).normalize()

    @property
    def is_base_valued_contract(self) -> bool:
        """True si la valeur du contrat (`ctValCcy`) est exprimée dans l'actif de base (ex. BTC sur BTC-USDT-SWAP)."""
        return self.ct_val_ccy == self.base_ccy

    @property
    def is_quote_valued_contract(self) -> bool:
        """True si la valeur du contrat (`ctValCcy`) est exprimée dans la devise de cotation (ex. USD sur BTC-USD-SWAP)."""
        return self.ct_val_ccy == self.quote_ccy

    @property
    def canonical_stark_symbol(self) -> str | None:
        """
        Retourne le symbole canonique Stark (ex. `'BTCUSDT'`) uniquement pour un SWAP linéaire
        libellé et réglé en `quote_ccy` (ex. `BTC-USDT-SWAP` avec `settle_ccy == quote_ccy`).
        Retourne `None` pour les contrats inverses (`BTC-USD-SWAP` réglé en `BTC`) afin d'éviter toute collision.
        """
        if self.settle_ccy == self.quote_ccy:
            return f"{self.base_ccy}{self.quote_ccy}"
        return None

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxSwapInstrument:
        """
        Parse et valide un dictionnaire JSON brut issu de `GET /api/v5/public/instruments?instType=SWAP`.
        Lève `OkxInvalidInstrumentError` si un champ essentiel est manquant, non numérique ou incohérent.
        """
        if not isinstance(raw, Mapping):
            raise OkxInvalidInstrumentError("Entrée instrument OKX invalide (objet JSON attendu).")

        inst_type = str(raw.get("instType", "SWAP")).strip().upper()
        if inst_type and inst_type != "SWAP":
            raise OkxInvalidInstrumentError(
                f"instType inattendu '{inst_type}' (attendu 'SWAP')."
            )

        inst_id = str(raw.get("instId", "")).strip().upper()
        if not inst_id or not inst_id.endswith("-SWAP"):
            raise OkxInvalidInstrumentError(
                f"instId SWAP invalide ou manquant : {raw.get('instId')!r}"
            )

        inst_parts = [p.strip().upper() for p in inst_id.split("-") if p.strip()]
        if len(inst_parts) != 3 or inst_parts[2] != "SWAP":
            raise OkxInvalidInstrumentError(
                f"Format instId SWAP non reconnu '{inst_id}' (attendu 'BASE-QUOTE-SWAP')."
            )
        inst_base, inst_quote = inst_parts[0], inst_parts[1]

        uly_raw = str(raw.get("uly", "")).strip().upper()
        if uly_raw:
            uly_pair = _extract_base_quote_from_pair(uly_raw)
            if uly_pair is None:
                raise OkxInvalidInstrumentError(f"Champ 'uly' malformé sur '{inst_id}' : {uly_raw!r}")
            if uly_pair != (inst_base, inst_quote):
                raise OkxInvalidInstrumentError(
                    f"Incohérence entre instId ('{inst_id}') et uly ('{uly_raw}')."
                )
        else:
            raise OkxInvalidInstrumentError(f"Champ essentiel 'uly' manquant sur '{inst_id}'.")

        settle_ccy = str(raw.get("settleCcy", "")).strip().upper()
        if not settle_ccy:
            raise OkxInvalidInstrumentError(f"Champ essentiel 'settleCcy' manquant sur '{inst_id}'.")

        ct_val_ccy = str(raw.get("ctValCcy", "")).strip().upper()
        if not ct_val_ccy:
            raise OkxInvalidInstrumentError(f"Champ essentiel 'ctValCcy' manquant sur '{inst_id}'.")

        state = str(raw.get("state", "")).strip().lower()
        if not state:
            raise OkxInvalidInstrumentError(f"Champ essentiel 'state' manquant sur '{inst_id}'.")

        ct_val = parse_positive_decimal(raw.get("ctVal"), f"{inst_id}.ctVal")

        raw_ct_mult = raw.get("ctMult")
        if raw_ct_mult is None or (isinstance(raw_ct_mult, str) and not raw_ct_mult.strip()):
            ct_mult = Decimal("1")
        else:
            ct_mult = parse_positive_decimal(raw_ct_mult, f"{inst_id}.ctMult")

        lot_sz = parse_positive_decimal(raw.get("lotSz"), f"{inst_id}.lotSz")
        min_sz = parse_positive_decimal(raw.get("minSz"), f"{inst_id}.minSz")
        tick_sz = parse_positive_decimal(raw.get("tickSz"), f"{inst_id}.tickSz")
        ct_type = str(raw.get("ctType", "")).strip().lower()

        max_lmt_sz = parse_optional_positive_decimal(raw.get("maxLmtSz"), f"{inst_id}.maxLmtSz")
        max_mkt_sz = parse_optional_positive_decimal(raw.get("maxMktSz"), f"{inst_id}.maxMktSz")
        lever = parse_optional_positive_decimal(raw.get("lever"), f"{inst_id}.lever")
        if lever is not None and lever < Decimal("1"):
            raise OkxInvalidInstrumentError(
                f"Le champ '{inst_id}.lever' doit être supérieur ou égal à 1 (reçu : {lever})."
            )

        return cls(
            inst_id=inst_id,
            uly=uly_raw,
            base_ccy=inst_base,
            quote_ccy=inst_quote,
            settle_ccy=settle_ccy,
            ct_val=ct_val,
            ct_val_ccy=ct_val_ccy,
            ct_mult=ct_mult,
            lot_sz=lot_sz,
            min_sz=min_sz,
            tick_sz=tick_sz,
            state=state,
            ct_type=ct_type,
            max_lmt_sz=max_lmt_sz,
            max_mkt_sz=max_mkt_sz,
            lever=lever,
        )


# ==============================================================================
# Phase 4 — Fonctions séparées de conversion et validation des quantités
# ==============================================================================


def ensure_instrument_tradable(
    instrument: OkxSwapInstrument,
    *,
    require_live: bool = True,
) -> None:
    """Vérifie que l'instrument est disponible au trading (`state == 'live'`) si exigé."""
    if require_live and not instrument.is_live:
        raise OkxInstrumentUnavailableError(
            f"L'instrument '{instrument.inst_id}' n'est pas disponible au trading (state='{instrument.state}')."
        )


def normalize_contracts_to_lot(
    instrument: OkxSwapInstrument,
    raw_contracts: Decimal | str | int,
    *,
    mode: LotRoundingMode = LotRoundingMode.DOWN,
) -> Decimal:
    """
    Normalise un nombre brut de contrats selon le pas `lotSz` de l'instrument.
    Par défaut (`LotRoundingMode.DOWN`), arrondit au multiple inférieur de `lotSz`
    afin de ne jamais dépasser la taille de risque maximale calculée.
    """
    contracts_dec = parse_strict_decimal(
        raw_contracts,
        "raw_contracts",
        error_cls=OkxQuantityError,
    )
    if contracts_dec < Decimal("0"):
        raise OkxQuantityError(
            f"Le nombre de contrats ne peut pas être négatif sur '{instrument.inst_id}' (reçu : {contracts_dec})."
        )

    lot_sz = instrument.lot_sz
    with localcontext() as ctx:
        ctx.prec = 50
        steps = contracts_dec / lot_sz
        rem = contracts_dec % lot_sz

        if mode == LotRoundingMode.EXACT:
            if rem != Decimal("0"):
                raise OkxQuantityError(
                    f"Le nombre de contrats ({contracts_dec}) n'est pas un multiple exact de lotSz ({lot_sz}) sur '{instrument.inst_id}'."
                )
            integral_steps = steps.to_integral_value(rounding=ROUND_DOWN)
        elif mode == LotRoundingMode.DOWN:
            integral_steps = steps.to_integral_value(rounding=ROUND_FLOOR)
        elif mode == LotRoundingMode.UP:
            integral_steps = steps.to_integral_value(rounding=ROUND_CEILING)
        elif mode == LotRoundingMode.NEAREST:
            integral_steps = steps.to_integral_value(rounding=ROUND_HALF_UP)
        else:
            raise OkxQuantityError(f"LotRoundingMode non reconnu : {mode!r}")

        normalized = (integral_steps * lot_sz).quantize(lot_sz)
        return normalized


def validate_min_size(
    instrument: OkxSwapInstrument,
    contracts: Decimal | str | int,
) -> Decimal:
    """Vérifie que le nombre de contrats atteint ou dépasse `minSz`."""
    contracts_dec = parse_strict_decimal(
        contracts,
        "contracts",
        error_cls=OkxQuantityError,
    )
    if contracts_dec < instrument.min_sz:
        raise OkxMinSizeError(
            f"Quantité en contrats ({contracts_dec}) inférieure au minimum minSz ({instrument.min_sz}) "
            f"sur '{instrument.inst_id}'."
        )
    return contracts_dec


def validate_max_size(
    instrument: OkxSwapInstrument,
    contracts: Decimal | str | int,
    *,
    order_type: OkxOrderSizingType | str = OkxOrderSizingType.LIMIT,
    require_limit_defined: bool = True,
) -> Decimal:
    """
    Vérifie que le nombre de contrats ne dépasse pas le maximum autorisé par l'instrument :
    - `maxLmtSz` pour un ordre `LIMIT`
    - `maxMktSz` pour un ordre `MARKET`
    """
    contracts_dec = parse_positive_decimal(
        contracts,
        "contracts",
        error_cls=OkxQuantityError,
    )
    if isinstance(order_type, OkxOrderSizingType):
        resolved_type = order_type
    elif isinstance(order_type, str):
        cleaned_type = order_type.strip().upper()
        try:
            resolved_type = OkxOrderSizingType(cleaned_type)
        except ValueError as exc:
            raise OkxQuantityError(
                f"Type d'ordre non supporté pour la vérification de taille maximale : {order_type!r}"
            ) from exc
    else:
        raise OkxQuantityError(
            f"Type d'ordre invalide ({type(order_type).__name__}) : 'LIMIT' ou 'MARKET' attendu."
        )

    if resolved_type == OkxOrderSizingType.LIMIT:
        max_allowed = instrument.max_lmt_sz
        limit_label = "maxLmtSz"
    else:
        max_allowed = instrument.max_mkt_sz
        limit_label = "maxMktSz"

    if max_allowed is None:
        if require_limit_defined:
            raise OkxInvalidInstrumentError(
                f"Métadonnée '{limit_label}' absente sur '{instrument.inst_id}' alors qu'une validation "
                f"de taille maximale {resolved_type.value} est exigée."
            )
        return contracts_dec

    if contracts_dec > max_allowed:
        raise OkxMaxSizeError(
            f"Quantité en contrats ({contracts_dec}) supérieure au plafond {limit_label} ({max_allowed}) "
            f"pour un ordre {resolved_type.value} sur '{instrument.inst_id}'."
        )
    return contracts_dec


def validate_instrument_leverage(
    instrument: OkxSwapInstrument,
    requested_leverage: Decimal | str | int,
    *,
    require_lever_defined: bool = True,
) -> Decimal:
    """
    Vérifie que le levier demandé est un `Decimal` >= 1 et ne dépasse jamais `instrument.lever`.
    Rejette tout `float`, `bool`, valeur `<= 0` ou `< 1`.
    """
    lev_dec = parse_strict_decimal(
        requested_leverage,
        "requested_leverage",
        error_cls=OkxLeverageError,
    )
    if lev_dec < Decimal("1"):
        raise OkxLeverageError(
            f"Le levier demandé ({lev_dec}) doit être supérieur ou égal à 1 sur '{instrument.inst_id}'."
        )
    if instrument.lever is None:
        if require_lever_defined:
            raise OkxInvalidInstrumentError(
                f"Métadonnée 'lever' absente sur '{instrument.inst_id}' alors que le contrôle de levier maximal est exigé."
            )
        return lev_dec
    if lev_dec > instrument.lever:
        raise OkxLeverageError(
            f"Le levier demandé ({lev_dec}) dépasse le levier maximal autorisé ({instrument.lever}) "
            f"sur '{instrument.inst_id}'."
        )
    return lev_dec


def validate_contract_quantity(
    instrument: OkxSwapInstrument,
    contracts: Decimal | str | int,
    *,
    require_live: bool = True,
) -> Decimal:
    """
    Valide qu'un nombre de contrats OKX `sz` est strictement positif, supérieur ou égal à `minSz`,
    et constitue un multiple exact de `lotSz`.
    """
    ensure_instrument_tradable(instrument, require_live=require_live)
    contracts_dec = parse_positive_decimal(
        contracts,
        "contracts",
        error_cls=OkxQuantityError,
    )
    validate_min_size(instrument, contracts_dec)
    return normalize_contracts_to_lot(
        instrument,
        contracts_dec,
        mode=LotRoundingMode.EXACT,
    )


def base_quantity_to_contracts(
    instrument: OkxSwapInstrument,
    base_quantity: Decimal | str | int,
    *,
    reference_price: Decimal | str | int | None = None,
    rounding: LotRoundingMode = LotRoundingMode.DOWN,
    require_live: bool = True,
) -> Decimal:
    """
    Convertit une quantité exprimée en actif de base (`base_ccy`, ex. BTC, ETH, SOL)
    en un nombre de contrats OKX SWAP normalisé selon `lotSz` et vérifié contre `minSz`.

    Conventions prises en charge sans ambiguïté :
    1. `ctValCcy == base_ccy` (ex. `BTC-USDT-SWAP`, `ctVal=0.01`, `ctValCcy='BTC'`) :
       `raw_contracts = base_quantity / (ctVal * ctMult)`
    2. `ctValCcy == quote_ccy` (ex. `BTC-USD-SWAP`, `ctVal=100`, `ctValCcy='USD'`) :
       Nécessite obligatoirement `reference_price > 0` (prix `quote_ccy` par `base_ccy`) :
       `raw_contracts = (base_quantity * reference_price) / (ctVal * ctMult)`
    3. Toute autre devise `ctValCcy` : lève `OkxInstrumentConversionError`.
    """
    ensure_instrument_tradable(instrument, require_live=require_live)
    qty_base = parse_positive_decimal(
        base_quantity,
        "base_quantity",
        error_cls=OkxQuantityError,
    )

    with localcontext() as ctx:
        ctx.prec = 50
        unit_val = instrument.ct_val * instrument.ct_mult

        if instrument.is_base_valued_contract:
            raw_contracts = qty_base / unit_val
        elif instrument.is_quote_valued_contract:
            if reference_price is None:
                raise OkxInstrumentConversionError(
                    f"Conversion ambiguë sur '{instrument.inst_id}' : ctValCcy='{instrument.ct_val_ccy}' "
                    f"(devise de cotation) exige un 'reference_price' explicite (> 0)."
                )
            ref_px = parse_positive_decimal(
                reference_price,
                "reference_price",
                error_cls=OkxInstrumentConversionError,
            )
            raw_contracts = (qty_base * ref_px) / unit_val
        else:
            raise OkxInstrumentConversionError(
                f"Convention ctValCcy='{instrument.ct_val_ccy}' non supportée sans ambiguïté sur "
                f"'{instrument.inst_id}' (base='{instrument.base_ccy}', quote='{instrument.quote_ccy}')."
            )

    normalized = normalize_contracts_to_lot(
        instrument,
        raw_contracts,
        mode=rounding,
    )
    validate_min_size(instrument, normalized)
    return normalized


def contracts_to_base_quantity(
    instrument: OkxSwapInstrument,
    contracts: Decimal | str | int,
    *,
    reference_price: Decimal | str | int | None = None,
    validate_contracts: bool = True,
    require_live: bool = False,
) -> Decimal:
    """
    Convertit un nombre de contrats OKX SWAP en quantité exacte d'actif de base (`base_ccy`).
    - Si `validate_contracts=True`, vérifie `contracts >= minSz` et multiple exact de `lotSz`
      (à désactiver uniquement pour convertir un fill partiel inférieur à `minSz`, ex. `accFillSz`).
    """
    ensure_instrument_tradable(instrument, require_live=require_live)
    if validate_contracts:
        contracts_dec = validate_contract_quantity(
            instrument,
            contracts,
            require_live=require_live,
        )
    else:
        contracts_dec = parse_strict_decimal(
            contracts,
            "contracts",
            error_cls=OkxQuantityError,
        )
        if contracts_dec < Decimal("0"):
            raise OkxQuantityError(
                f"Le nombre de contrats ne peut pas être négatif (reçu : {contracts_dec})."
            )

    with localcontext() as ctx:
        ctx.prec = 50
        unit_val = instrument.ct_val * instrument.ct_mult

        if instrument.is_base_valued_contract:
            base_qty = contracts_dec * unit_val
            return base_qty.normalize() if base_qty != Decimal("0") else Decimal("0")

        if instrument.is_quote_valued_contract:
            if reference_price is None:
                raise OkxInstrumentConversionError(
                    f"Conversion contrats -> base ambiguë sur '{instrument.inst_id}' : "
                    f"ctValCcy='{instrument.ct_val_ccy}' exige un 'reference_price' explicite (> 0)."
                )
            ref_px = parse_positive_decimal(
                reference_price,
                "reference_price",
                error_cls=OkxInstrumentConversionError,
            )
            base_qty = (contracts_dec * unit_val) / ref_px
            # Conserver une précision élevée (18 décimales significatives normalisées) sans float
            quantized = base_qty.quantize(Decimal("0.000000000000000001"), rounding=ROUND_HALF_UP)
            return quantized.normalize() if quantized != Decimal("0") else Decimal("0")

        raise OkxInstrumentConversionError(
            f"Convention ctValCcy='{instrument.ct_val_ccy}' non supportée sur '{instrument.inst_id}'."
        )


# ==============================================================================
# Phase 5 — Validation et normalisation des prix selon `tickSz`
# ==============================================================================


def validate_price(
    instrument: OkxSwapInstrument,
    price: Decimal | str | int,
    *,
    require_tick_aligned: bool = False,
    require_live: bool = True,
) -> Decimal:
    """
    Vérifie qu'un prix est un `Decimal` fini, strictement positif (`> 0`), sans passage par `float`.
    Si `require_tick_aligned=True`, vérifie en outre qu'il est un multiple exact de `tickSz`.
    """
    ensure_instrument_tradable(instrument, require_live=require_live)
    px = parse_positive_decimal(
        price,
        "price",
        error_cls=OkxPriceError,
    )
    if require_tick_aligned:
        with localcontext() as ctx:
            ctx.prec = 50
            if (px % instrument.tick_sz) != Decimal("0"):
                raise OkxPriceError(
                    f"Le prix {px} n'est pas aligné sur tickSz ({instrument.tick_sz}) "
                    f"pour '{instrument.inst_id}'."
                )
    return px


def normalize_price_to_tick(
    instrument: OkxSwapInstrument,
    price: Decimal | str | int,
    *,
    mode: PriceRoundingMode = PriceRoundingMode.NEAREST,
    require_live: bool = True,
) -> Decimal:
    """
    Normalise un prix valide (`> 0`) selon le pas de cotation `tickSz` de l'instrument
    en appliquant explicitement le sens d'arrondi demandé (`EXACT`, `DOWN`, `UP`, `NEAREST`).
    Ne transforme jamais silencieusement un prix invalide (`<= 0`, `float`, `NaN`) ou un résultat nul en prix valide.
    """
    px = validate_price(
        instrument,
        price,
        require_tick_aligned=(mode == PriceRoundingMode.EXACT),
        require_live=require_live,
    )
    tick_sz = instrument.tick_sz

    with localcontext() as ctx:
        ctx.prec = 50
        steps = px / tick_sz

        if mode == PriceRoundingMode.EXACT:
            integral_steps = steps.to_integral_value(rounding=ROUND_DOWN)
        elif mode == PriceRoundingMode.DOWN:
            integral_steps = steps.to_integral_value(rounding=ROUND_FLOOR)
        elif mode == PriceRoundingMode.UP:
            integral_steps = steps.to_integral_value(rounding=ROUND_CEILING)
        elif mode == PriceRoundingMode.NEAREST:
            integral_steps = steps.to_integral_value(rounding=ROUND_HALF_UP)
        else:
            raise OkxPriceError(f"PriceRoundingMode non reconnu : {mode!r}")

        normalized = (integral_steps * tick_sz).quantize(tick_sz)

    if normalized <= Decimal("0"):
        raise OkxPriceError(
            f"Le prix {px} normalisé selon tickSz ({tick_sz}, mode={mode.value}) devient nul ou négatif "
            f"sur '{instrument.inst_id}'."
        )
    return normalized


# ==============================================================================
# Phase 6 — Cache mémoire des métadonnées d'instruments OKX SWAP
# ==============================================================================


def symbol_to_okx_swap_inst_id(symbol_or_inst_id: str, *, settle_ccy: str = "USDT") -> str:
    """
    Normalise un identifiant en `instId` OKX SWAP :
    - `'BTC-USDT-SWAP'` -> `'BTC-USDT-SWAP'`
    - `'BTCUSDT'` (avec `settle_ccy='USDT'`) -> `'BTC-USDT-SWAP'`
    """
    cleaned = (symbol_or_inst_id or "").strip().upper()
    if not cleaned:
        raise OkxInvalidInstrumentError("Identifiant d'instrument ou symbole vide.")
    if "-" in cleaned:
        if not cleaned.endswith("-SWAP"):
            raise OkxInvalidInstrumentError(
                f"Identifiant OKX non-SWAP '{cleaned}' (attendu '*-SWAP')."
            )
        return cleaned

    quote = settle_ccy.strip().upper()
    if quote and cleaned.endswith(quote) and len(cleaned) > len(quote):
        base = cleaned[: -len(quote)]
        return f"{base}-{quote}-SWAP"

    raise OkxInvalidInstrumentError(
        f"Impossible de déduire un instId SWAP OKX depuis '{symbol_or_inst_id}' (settle_ccy='{settle_ccy}')."
    )


class OkxSwapInstrumentCache:
    """
    Cache en mémoire non-bloquant des métadonnées validées `OkxSwapInstrument`.
    - Ne stocke et ne retourne jamais d'instrument aux métadonnées invalides.
    - Peut être peuplé directement hors ligne dans les tests via `load_from_payloads()` ou `put()`.
    - Préserve l'état précédent en cas d'échec complet d'un rafraîchissement.
    """

    def __init__(self, instruments: Iterable[OkxSwapInstrument] | None = None) -> None:
        self._by_inst_id: dict[str, OkxSwapInstrument] = {}
        self._by_stark_symbol: dict[str, str] = {}
        self._last_refreshed_at: datetime | None = None
        if instruments is not None:
            for inst in instruments:
                self.put(inst)

    @property
    def size(self) -> int:
        return len(self._by_inst_id)

    @property
    def last_refreshed_at(self) -> datetime | None:
        return self._last_refreshed_at

    def all(self) -> tuple[OkxSwapInstrument, ...]:
        return tuple(self._by_inst_id[k] for k in sorted(self._by_inst_id.keys()))

    def clear(self) -> None:
        self._by_inst_id.clear()
        self._by_stark_symbol.clear()
        self._last_refreshed_at = None

    def put(self, instrument: OkxSwapInstrument) -> None:
        """Insère ou met à jour un `OkxSwapInstrument` déjà validé."""
        if not isinstance(instrument, OkxSwapInstrument):
            raise OkxInvalidInstrumentError(
                f"Instance OkxSwapInstrument attendue dans le cache (reçu : {type(instrument).__name__})."
            )
        self._by_inst_id[instrument.inst_id] = instrument
        stark_sym = instrument.canonical_stark_symbol
        if stark_sym is not None:
            self._by_stark_symbol[stark_sym] = instrument.inst_id
        self._last_refreshed_at = datetime.now(timezone.utc)

    def load_from_payloads(
        self,
        raw_payloads: Iterable[Mapping[str, Any]],
        *,
        replace: bool = True,
        strict: bool = False,
    ) -> tuple[int, list[str]]:
        """
        Charge une liste de dictionnaires JSON OKX bruts dans le cache.
        - Si `strict=True`, la moindre entrée invalide lève `OkxInvalidInstrumentError` sans modifier le cache.
        - Si `strict=False` (défaut lors d'un listing global OKX contenant des centaines de paires exotiques),
          les entrées invalides sont rejetées et journalisées, et seules les entrées 100 % valides sont mises en cache.
        - Si `replace=True` et qu'aucun instrument valide n'a pu être extrait d'une liste non vide,
          lève `OkxInvalidInstrumentError` et conserve le cache existant intact.
        Retourne `(nb_instruments_valides_charges, liste_des_erreurs_rejetees)`.
        """
        parsed_by_id: dict[str, OkxSwapInstrument] = {}
        parsed_by_sym: dict[str, str] = {}
        rejected_errors: list[str] = []
        saw_any = False

        for idx, item in enumerate(raw_payloads):
            saw_any = True
            try:
                inst = OkxSwapInstrument.from_okx_dict(item)
            except OkxInvalidInstrumentError as exc:
                if strict:
                    raise
                msg = f"index={idx} ({item.get('instId', '?') if isinstance(item, Mapping) else '?'}) : {exc}"
                rejected_errors.append(msg)
                logger.warning("[OkxSwapInstrumentCache] Instrument invalide ignoré : %s", msg)
                continue

            parsed_by_id[inst.inst_id] = inst
            stark_sym = inst.canonical_stark_symbol
            if stark_sym is not None:
                parsed_by_sym[stark_sym] = inst.inst_id

        if saw_any and not parsed_by_id:
            raise OkxInvalidInstrumentError(
                "Aucun instrument SWAP valide n'a pu être extrait de la réponse OKX."
            )

        if replace:
            self._by_inst_id = parsed_by_id
            self._by_stark_symbol = parsed_by_sym
        else:
            self._by_inst_id.update(parsed_by_id)
            self._by_stark_symbol.update(parsed_by_sym)

        self._last_refreshed_at = datetime.now(timezone.utc)
        return len(parsed_by_id), rejected_errors

    def get(
        self,
        inst_id: str,
        *,
        require_live: bool = False,
    ) -> OkxSwapInstrument:
        """Récupère un instrument depuis le cache par son `instId` exact (ex. `'BTC-USDT-SWAP'`)."""
        key = (inst_id or "").strip().upper()
        inst = self._by_inst_id.get(key)
        if inst is None:
            raise OkxInstrumentNotFoundError(
                f"Instrument OKX SWAP '{key}' introuvable dans le cache."
            )
        ensure_instrument_tradable(inst, require_live=require_live)
        return inst

    def get_by_symbol_or_inst_id(
        self,
        identifier: str,
        *,
        require_live: bool = False,
    ) -> OkxSwapInstrument:
        """
        Récupère un instrument par `instId` (`'BTC-USDT-SWAP'`) ou par symbole canonique Stark (`'BTCUSDT'`).
        """
        key = (identifier or "").strip().upper()
        if not key:
            raise OkxInstrumentNotFoundError("Identifiant d'instrument vide.")

        inst = self._by_inst_id.get(key)
        if inst is None:
            mapped_inst_id = self._by_stark_symbol.get(key)
            if mapped_inst_id is not None:
                inst = self._by_inst_id.get(mapped_inst_id)

        if inst is None:
            raise OkxInstrumentNotFoundError(
                f"Instrument OKX SWAP '{key}' introuvable dans le cache."
            )
        ensure_instrument_tradable(inst, require_live=require_live)
        return inst
