"""
market/okx_models.py

Modèles de données typés et immuables représentant les réponses de consultation
REST privées OKX V5 (Lot OKX B2.2.1 — Ordres, Positions, Historique de positions et Fills).

Règles strictes :
- Indépendance totale vis-à-vis des modèles métier internes de Stark (`Trade`, `VirtualOrder`, etc.).
- Conversion stricte en `Decimal` (rejet de tout `float`, `bool`, `NaN` ou `Infinity`).
- Gestion fidèle des champs absents ou chaînes vides (`""` -> `None` pour les champs numériques optionnels,
  sans jamais inventer `Decimal("0")` lorsqu'une donnée est absente).
- Aucune logique de décision métier (pas de calcul de PnL Stark ni de mutation d'état).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping

from market.okx_futures_gateway import OkxInvalidResponseError


def _parse_okx_decimal_opt(value: Any, field_name: str) -> Decimal | None:
    """
    Parse un champ numérique optionnel d'une réponse OKX V5 en `Decimal`.
    - `None` ou `""` -> `None`.
    - `float` ou `bool` -> lève `OkxInvalidResponseError` (zéro float).
    - Chaîne malformée ou `NaN`/`Inf` -> lève `OkxInvalidResponseError`.
    """
    if value is None:
        return None
    if isinstance(value, bool) or isinstance(value, float):
        raise OkxInvalidResponseError(
            f"Type interdit '{type(value).__name__}' reçu dans le champ OKX '{field_name}' ({value!r})."
        )
    if isinstance(value, Decimal):
        dec = value
    elif isinstance(value, int):
        dec = Decimal(value)
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        try:
            dec = Decimal(raw)
        except InvalidOperation as exc:
            raise OkxInvalidResponseError(
                f"Valeur Decimal malformée dans le champ OKX '{field_name}' : {value!r}"
            ) from exc
    else:
        raise OkxInvalidResponseError(
            f"Type inattendu '{type(value).__name__}' dans le champ OKX '{field_name}'."
        )

    if not dec.is_finite():
        raise OkxInvalidResponseError(
            f"Valeur non finie (NaN/Inf) dans le champ OKX '{field_name}' : {value!r}"
        )
    return dec


def _parse_okx_decimal_req(
    value: Any,
    field_name: str,
    *,
    strictly_positive: bool = False,
    non_negative: bool = False,
) -> Decimal:
    """Parse un champ numérique obligatoire d'une réponse OKX V5 en `Decimal`."""
    dec = _parse_okx_decimal_opt(value, field_name)
    if dec is None:
        raise OkxInvalidResponseError(f"Champ numérique obligatoire OKX '{field_name}' manquant ou vide.")
    if strictly_positive and dec <= Decimal("0"):
        raise OkxInvalidResponseError(
            f"Champ OKX '{field_name}' doit être strictement positif (reçu : {dec})."
        )
    if non_negative and dec < Decimal("0"):
        raise OkxInvalidResponseError(
            f"Champ OKX '{field_name}' ne peut pas être négatif (reçu : {dec})."
        )
    return dec


def _parse_okx_ts_ms_opt(value: Any, field_name: str) -> int | None:
    """Parse un timestamp OKX V5 en millisecondes (`str` ou `int`) vers `int | None`."""
    if value is None:
        return None
    if isinstance(value, bool) or isinstance(value, float):
        raise OkxInvalidResponseError(
            f"Type interdit '{type(value).__name__}' pour le timestamp OKX '{field_name}'."
        )
    raw = str(value).strip()
    if not raw:
        return None
    try:
        ts_val = int(raw)
    except ValueError as exc:
        raise OkxInvalidResponseError(
            f"Timestamp OKX invalide pour '{field_name}' : {value!r}"
        ) from exc
    if ts_val < 0:
        raise OkxInvalidResponseError(
            f"Timestamp OKX négatif invalide pour '{field_name}' : {ts_val}"
        )
    return ts_val


def _parse_okx_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    return str(value).strip().lower() == "true"


def _req_non_empty_str(raw: Mapping[str, Any], key: str, context: str) -> str:
    val = raw.get(key)
    if val is None or isinstance(val, bool):
        raise OkxInvalidResponseError(f"Champ obligatoire '{key}' absent dans {context}.")
    cleaned = str(val).strip()
    if not cleaned:
        raise OkxInvalidResponseError(f"Champ obligatoire '{key}' vide dans {context}.")
    return cleaned


def _opt_str(raw: Mapping[str, Any], key: str) -> str:
    val = raw.get(key)
    if val is None:
        return ""
    return str(val).strip()


def ms_to_utc_datetime(ts_ms: int | None) -> datetime | None:
    """Convertit un timestamp OKX en millisecondes vers un `datetime` UTC."""
    if ts_ms is None:
        return None
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)


# ==============================================================================
# 1. Modèle d'Ordre OKX V5 (`orders-pending`, `order`, `orders-history`, `orders-history-archive`)
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxOrderData:
    """Représentation typée d'un ordre retourné par OKX V5."""

    inst_type: str
    inst_id: str
    ord_id: str
    cl_ord_id: str
    tag: str
    ord_type: str
    side: str
    pos_side: str
    td_mode: str
    state: str
    px: Decimal | None
    sz: Decimal
    acc_fill_sz: Decimal | None
    avg_px: Decimal | None
    fill_px: Decimal | None
    fill_sz: Decimal | None
    fill_time_ms: int | None
    lever: Decimal | None
    fee: Decimal | None
    fee_ccy: str
    rebate: Decimal | None
    rebate_ccy: str
    pnl: Decimal | None
    reduce_only: bool
    tp_trigger_px: Decimal | None
    tp_ord_px: Decimal | None
    sl_trigger_px: Decimal | None
    sl_ord_px: Decimal | None
    cancel_source: str
    cancel_source_reason: str
    c_time_ms: int | None
    u_time_ms: int | None
    raw: dict[str, Any]

    @property
    def created_at_utc(self) -> datetime | None:
        return ms_to_utc_datetime(self.c_time_ms)

    @property
    def updated_at_utc(self) -> datetime | None:
        return ms_to_utc_datetime(self.u_time_ms)

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxOrderData:
        if not isinstance(raw, Mapping):
            raise OkxInvalidResponseError("Objet JSON attendu pour un ordre OKX.")

        inst_id = _req_non_empty_str(raw, "instId", "OkxOrderData").upper()
        ord_id = _req_non_empty_str(raw, "ordId", "OkxOrderData")
        state = _req_non_empty_str(raw, "state", "OkxOrderData").lower()
        side = _req_non_empty_str(raw, "side", "OkxOrderData").lower()
        ord_type = _req_non_empty_str(raw, "ordType", "OkxOrderData").lower()

        return cls(
            inst_type=_opt_str(raw, "instType").upper(),
            inst_id=inst_id,
            ord_id=ord_id,
            cl_ord_id=_opt_str(raw, "clOrdId"),
            tag=_opt_str(raw, "tag"),
            ord_type=ord_type,
            side=side,
            pos_side=_opt_str(raw, "posSide").lower(),
            td_mode=_opt_str(raw, "tdMode").lower(),
            state=state,
            px=_parse_okx_decimal_opt(raw.get("px"), "order.px"),
            sz=_parse_okx_decimal_req(raw.get("sz"), "order.sz", strictly_positive=True),
            acc_fill_sz=_parse_okx_decimal_opt(raw.get("accFillSz"), "order.accFillSz"),
            avg_px=_parse_okx_decimal_opt(raw.get("avgPx"), "order.avgPx"),
            fill_px=_parse_okx_decimal_opt(raw.get("fillPx"), "order.fillPx"),
            fill_sz=_parse_okx_decimal_opt(raw.get("fillSz"), "order.fillSz"),
            fill_time_ms=_parse_okx_ts_ms_opt(raw.get("fillTime"), "order.fillTime"),
            lever=_parse_okx_decimal_opt(raw.get("lever"), "order.lever"),
            fee=_parse_okx_decimal_opt(raw.get("fee"), "order.fee"),
            fee_ccy=_opt_str(raw, "feeCcy").upper(),
            rebate=_parse_okx_decimal_opt(raw.get("rebate"), "order.rebate"),
            rebate_ccy=_opt_str(raw, "rebateCcy").upper(),
            pnl=_parse_okx_decimal_opt(raw.get("pnl"), "order.pnl"),
            reduce_only=_parse_okx_bool(raw.get("reduceOnly")),
            tp_trigger_px=_parse_okx_decimal_opt(raw.get("tpTriggerPx"), "order.tpTriggerPx"),
            tp_ord_px=_parse_okx_decimal_opt(raw.get("tpOrdPx"), "order.tpOrdPx"),
            sl_trigger_px=_parse_okx_decimal_opt(raw.get("slTriggerPx"), "order.slTriggerPx"),
            sl_ord_px=_parse_okx_decimal_opt(raw.get("slOrdPx"), "order.slOrdPx"),
            cancel_source=_opt_str(raw, "cancelSource"),
            cancel_source_reason=_opt_str(raw, "cancelSourceReason"),
            c_time_ms=_parse_okx_ts_ms_opt(raw.get("cTime"), "order.cTime"),
            u_time_ms=_parse_okx_ts_ms_opt(raw.get("uTime"), "order.uTime"),
            raw=dict(raw),
        )


# ==============================================================================
# 2. Modèle de Position Ouverte OKX V5 (`GET /api/v5/account/positions`)
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxPositionData:
    """Représentation typée d'une position retournée par `GET /api/v5/account/positions`."""

    inst_type: str
    inst_id: str
    pos_id: str
    mgn_mode: str
    pos_side: str
    pos: Decimal
    avail_pos: Decimal | None
    avg_px: Decimal | None
    mark_px: Decimal | None
    liq_px: Decimal | None
    lever: Decimal | None
    margin: Decimal | None
    imr: Decimal | None
    mmr: Decimal | None
    mgn_ratio: Decimal | None
    upl: Decimal | None
    upl_ratio: Decimal | None
    realized_pnl: Decimal | None
    fee: Decimal | None
    funding_fee: Decimal | None
    ccy: str
    last_trade_id: str
    c_time_ms: int | None
    u_time_ms: int | None
    raw: dict[str, Any]

    @property
    def created_at_utc(self) -> datetime | None:
        return ms_to_utc_datetime(self.c_time_ms)

    @property
    def updated_at_utc(self) -> datetime | None:
        return ms_to_utc_datetime(self.u_time_ms)

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxPositionData:
        if not isinstance(raw, Mapping):
            raise OkxInvalidResponseError("Objet JSON attendu pour une position OKX.")

        inst_id = _req_non_empty_str(raw, "instId", "OkxPositionData").upper()
        pos = _parse_okx_decimal_req(raw.get("pos"), "position.pos")

        return cls(
            inst_type=_opt_str(raw, "instType").upper(),
            inst_id=inst_id,
            pos_id=_opt_str(raw, "posId"),
            mgn_mode=_opt_str(raw, "mgnMode").lower(),
            pos_side=_opt_str(raw, "posSide").lower(),
            pos=pos,
            avail_pos=_parse_okx_decimal_opt(raw.get("availPos"), "position.availPos"),
            avg_px=_parse_okx_decimal_opt(raw.get("avgPx"), "position.avgPx"),
            mark_px=_parse_okx_decimal_opt(raw.get("markPx"), "position.markPx"),
            liq_px=_parse_okx_decimal_opt(raw.get("liqPx"), "position.liqPx"),
            lever=_parse_okx_decimal_opt(raw.get("lever"), "position.lever"),
            margin=_parse_okx_decimal_opt(raw.get("margin"), "position.margin"),
            imr=_parse_okx_decimal_opt(raw.get("imr"), "position.imr"),
            mmr=_parse_okx_decimal_opt(raw.get("mmr"), "position.mmr"),
            mgn_ratio=_parse_okx_decimal_opt(raw.get("mgnRatio"), "position.mgnRatio"),
            upl=_parse_okx_decimal_opt(raw.get("upl"), "position.upl"),
            upl_ratio=_parse_okx_decimal_opt(raw.get("uplRatio"), "position.uplRatio"),
            realized_pnl=_parse_okx_decimal_opt(raw.get("realizedPnl"), "position.realizedPnl"),
            fee=_parse_okx_decimal_opt(raw.get("fee"), "position.fee"),
            funding_fee=_parse_okx_decimal_opt(raw.get("fundingFee"), "position.fundingFee"),
            ccy=_opt_str(raw, "ccy").upper(),
            last_trade_id=_opt_str(raw, "tradeId"),
            c_time_ms=_parse_okx_ts_ms_opt(raw.get("cTime"), "position.cTime"),
            u_time_ms=_parse_okx_ts_ms_opt(raw.get("uTime"), "position.uTime"),
            raw=dict(raw),
        )


# ==============================================================================
# 3. Modèle d'Historique de Position OKX V5 (`GET /api/v5/account/positions-history`)
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxPositionHistoryData:
    """Représentation typée d'une entrée de `GET /api/v5/account/positions-history`."""

    inst_type: str
    inst_id: str
    pos_id: str
    mgn_mode: str
    pos_side: str
    direction: str
    close_type: str
    open_avg_px: Decimal | None
    close_avg_px: Decimal | None
    open_max_pos: Decimal | None
    close_total_pos: Decimal | None
    pnl: Decimal | None
    realized_pnl: Decimal | None
    pnl_ratio: Decimal | None
    fee: Decimal | None
    funding_fee: Decimal | None
    liq_penalty: Decimal | None
    lever: Decimal | None
    ccy: str
    uly: str
    c_time_ms: int | None
    u_time_ms: int | None
    raw: dict[str, Any]

    @property
    def created_at_utc(self) -> datetime | None:
        return ms_to_utc_datetime(self.c_time_ms)

    @property
    def updated_at_utc(self) -> datetime | None:
        return ms_to_utc_datetime(self.u_time_ms)

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxPositionHistoryData:
        if not isinstance(raw, Mapping):
            raise OkxInvalidResponseError("Objet JSON attendu pour un historique de position OKX.")

        inst_id = _req_non_empty_str(raw, "instId", "OkxPositionHistoryData").upper()

        return cls(
            inst_type=_opt_str(raw, "instType").upper(),
            inst_id=inst_id,
            pos_id=_opt_str(raw, "posId"),
            mgn_mode=_opt_str(raw, "mgnMode").lower(),
            pos_side=_opt_str(raw, "posSide").lower(),
            direction=_opt_str(raw, "direction").lower(),
            close_type=_opt_str(raw, "type"),
            open_avg_px=_parse_okx_decimal_opt(raw.get("openAvgPx"), "pos_history.openAvgPx"),
            close_avg_px=_parse_okx_decimal_opt(raw.get("closeAvgPx"), "pos_history.closeAvgPx"),
            open_max_pos=_parse_okx_decimal_opt(raw.get("openMaxPos"), "pos_history.openMaxPos"),
            close_total_pos=_parse_okx_decimal_opt(raw.get("closeTotalPos"), "pos_history.closeTotalPos"),
            pnl=_parse_okx_decimal_opt(raw.get("pnl"), "pos_history.pnl"),
            realized_pnl=_parse_okx_decimal_opt(raw.get("realizedPnl"), "pos_history.realizedPnl"),
            pnl_ratio=_parse_okx_decimal_opt(raw.get("pnlRatio"), "pos_history.pnlRatio"),
            fee=_parse_okx_decimal_opt(raw.get("fee"), "pos_history.fee"),
            funding_fee=_parse_okx_decimal_opt(raw.get("fundingFee"), "pos_history.fundingFee"),
            liq_penalty=_parse_okx_decimal_opt(raw.get("liqPenalty"), "pos_history.liqPenalty"),
            lever=_parse_okx_decimal_opt(raw.get("lever"), "pos_history.lever"),
            ccy=_opt_str(raw, "ccy").upper(),
            uly=_opt_str(raw, "uly").upper(),
            c_time_ms=_parse_okx_ts_ms_opt(raw.get("cTime"), "pos_history.cTime"),
            u_time_ms=_parse_okx_ts_ms_opt(raw.get("uTime"), "pos_history.uTime"),
            raw=dict(raw),
        )


# ==============================================================================
# 4. Modèle de Fill / Exécution OKX V5 (`GET /api/v5/trade/fills` & `fills-history`)
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxFillData:
    """Représentation typée d'une exécution (fill) retournée par OKX V5."""

    inst_type: str
    inst_id: str
    trade_id: str
    ord_id: str
    cl_ord_id: str
    bill_id: str
    sub_type: str
    side: str
    pos_side: str
    exec_type: str
    fill_px: Decimal
    fill_sz: Decimal
    fill_pnl: Decimal | None
    fee: Decimal | None
    fee_ccy: str
    ts_ms: int | None
    fill_time_ms: int | None
    raw: dict[str, Any]

    @property
    def executed_at_utc(self) -> datetime | None:
        return ms_to_utc_datetime(self.fill_time_ms if self.fill_time_ms is not None else self.ts_ms)

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxFillData:
        if not isinstance(raw, Mapping):
            raise OkxInvalidResponseError("Objet JSON attendu pour un fill OKX.")

        inst_id = _req_non_empty_str(raw, "instId", "OkxFillData").upper()
        ord_id = _req_non_empty_str(raw, "ordId", "OkxFillData")
        side = _req_non_empty_str(raw, "side", "OkxFillData").lower()

        return cls(
            inst_type=_opt_str(raw, "instType").upper(),
            inst_id=inst_id,
            trade_id=_opt_str(raw, "tradeId"),
            ord_id=ord_id,
            cl_ord_id=_opt_str(raw, "clOrdId"),
            bill_id=_opt_str(raw, "billId"),
            sub_type=_opt_str(raw, "subType"),
            side=side,
            pos_side=_opt_str(raw, "posSide").lower(),
            exec_type=_opt_str(raw, "execType").upper(),
            fill_px=_parse_okx_decimal_req(raw.get("fillPx"), "fill.fillPx", strictly_positive=True),
            fill_sz=_parse_okx_decimal_req(raw.get("fillSz"), "fill.fillSz", strictly_positive=True),
            fill_pnl=_parse_okx_decimal_opt(raw.get("fillPnl"), "fill.fillPnl"),
            fee=_parse_okx_decimal_opt(raw.get("fee"), "fill.fee"),
            fee_ccy=_opt_str(raw, "feeCcy").upper(),
            ts_ms=_parse_okx_ts_ms_opt(raw.get("ts"), "fill.ts"),
            fill_time_ms=_parse_okx_ts_ms_opt(raw.get("fillTime"), "fill.fillTime"),
            raw=dict(raw),
        )


# ==============================================================================
# 5. Modèle d'Ordre Algo OKX V5 (`orders-algo-pending` & `orders-algo-history`)
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxAlgoOrderData:
    """Représentation typée d'un ordre conditionnel / OCO / trigger OKX V5."""

    inst_type: str
    inst_id: str
    algo_id: str
    algo_cl_ord_id: str
    cl_ord_id: str
    ord_id: str
    ord_id_list: tuple[str, ...]
    ord_type: str
    side: str
    pos_side: str
    td_mode: str
    state: str
    sz: Decimal | None
    close_fraction: Decimal | None
    lever: Decimal | None
    tp_trigger_px: Decimal | None
    tp_trigger_px_type: str
    tp_ord_px: Decimal | None
    sl_trigger_px: Decimal | None
    sl_trigger_px_type: str
    sl_ord_px: Decimal | None
    trigger_px: Decimal | None
    ord_px: Decimal | None
    actual_sz: Decimal | None
    actual_px: Decimal | None
    actual_side: str
    reduce_only: bool
    trigger_time_ms: int | None
    c_time_ms: int | None
    u_time_ms: int | None
    raw: dict[str, Any]

    @property
    def created_at_utc(self) -> datetime | None:
        return ms_to_utc_datetime(self.c_time_ms)

    @property
    def updated_at_utc(self) -> datetime | None:
        return ms_to_utc_datetime(self.u_time_ms)

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxAlgoOrderData:
        if not isinstance(raw, Mapping):
            raise OkxInvalidResponseError("Objet JSON attendu pour un ordre Algo OKX.")

        inst_id = _req_non_empty_str(raw, "instId", "OkxAlgoOrderData").upper()
        algo_id = _req_non_empty_str(raw, "algoId", "OkxAlgoOrderData")
        ord_type = _req_non_empty_str(raw, "ordType", "OkxAlgoOrderData").lower()
        side = _req_non_empty_str(raw, "side", "OkxAlgoOrderData").lower()
        state = _req_non_empty_str(raw, "state", "OkxAlgoOrderData").lower()

        raw_ord_list = raw.get("ordIdList")
        ord_id_list: tuple[str, ...] = ()
        if isinstance(raw_ord_list, list):
            ord_id_list = tuple(str(x).strip() for x in raw_ord_list if str(x).strip())

        return cls(
            inst_type=_opt_str(raw, "instType").upper(),
            inst_id=inst_id,
            algo_id=algo_id,
            algo_cl_ord_id=_opt_str(raw, "algoClOrdId"),
            cl_ord_id=_opt_str(raw, "clOrdId"),
            ord_id=_opt_str(raw, "ordId"),
            ord_id_list=ord_id_list,
            ord_type=ord_type,
            side=side,
            pos_side=_opt_str(raw, "posSide").lower(),
            td_mode=_opt_str(raw, "tdMode").lower(),
            state=state,
            sz=_parse_okx_decimal_opt(raw.get("sz"), "algo.sz"),
            close_fraction=_parse_okx_decimal_opt(raw.get("closeFraction"), "algo.closeFraction"),
            lever=_parse_okx_decimal_opt(raw.get("lever"), "algo.lever"),
            tp_trigger_px=_parse_okx_decimal_opt(raw.get("tpTriggerPx"), "algo.tpTriggerPx"),
            tp_trigger_px_type=_opt_str(raw, "tpTriggerPxType").lower(),
            tp_ord_px=_parse_okx_decimal_opt(raw.get("tpOrdPx"), "algo.tpOrdPx"),
            sl_trigger_px=_parse_okx_decimal_opt(raw.get("slTriggerPx"), "algo.slTriggerPx"),
            sl_trigger_px_type=_opt_str(raw, "slTriggerPxType").lower(),
            sl_ord_px=_parse_okx_decimal_opt(raw.get("slOrdPx"), "algo.slOrdPx"),
            trigger_px=_parse_okx_decimal_opt(raw.get("triggerPx"), "algo.triggerPx"),
            ord_px=_parse_okx_decimal_opt(raw.get("ordPx"), "algo.ordPx"),
            actual_sz=_parse_okx_decimal_opt(raw.get("actualSz"), "algo.actualSz"),
            actual_px=_parse_okx_decimal_opt(raw.get("actualPx"), "algo.actualPx"),
            actual_side=_opt_str(raw, "actualSide").lower(),
            reduce_only=_parse_okx_bool(raw.get("reduceOnly")),
            trigger_time_ms=_parse_okx_ts_ms_opt(raw.get("triggerTime"), "algo.triggerTime"),
            c_time_ms=_parse_okx_ts_ms_opt(raw.get("cTime"), "algo.cTime"),
            u_time_ms=_parse_okx_ts_ms_opt(raw.get("uTime"), "algo.uTime"),
            raw=dict(raw),
        )


# ==============================================================================
# 6. Modèle d'Information de Levier (`GET /api/v5/account/leverage-info`)
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxLeverageInfoData:
    """Représentation typée du levier configuré retourné par `GET /api/v5/account/leverage-info`."""

    inst_id: str
    mgn_mode: str
    pos_side: str
    lever: Decimal
    raw: dict[str, Any]

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxLeverageInfoData:
        if not isinstance(raw, Mapping):
            raise OkxInvalidResponseError("Objet JSON attendu pour leverage-info OKX.")

        inst_id = _req_non_empty_str(raw, "instId", "OkxLeverageInfoData").upper()
        mgn_mode = _req_non_empty_str(raw, "mgnMode", "OkxLeverageInfoData").lower()
        lever = _parse_okx_decimal_req(raw.get("lever"), "leverage_info.lever", strictly_positive=True)
        if lever < Decimal("1"):
            raise OkxInvalidResponseError(
                f"Levier OKX invalide (< 1) reçu dans leverage-info sur '{inst_id}' : {lever}"
            )

        return cls(
            inst_id=inst_id,
            mgn_mode=mgn_mode,
            pos_side=_opt_str(raw, "posSide").lower(),
            lever=lever,
            raw=dict(raw),
        )


# ==============================================================================
# 7. Modèles de réponses des endpoints POST Demo verrouillés (Lot B2.4.2)
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxSetLeverageResult:
    """Réponse typée de `POST /api/v5/account/set-leverage`."""

    inst_id: str
    mgn_mode: str
    pos_side: str
    lever: Decimal
    raw: dict[str, Any]

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxSetLeverageResult:
        if not isinstance(raw, Mapping):
            raise OkxInvalidResponseError("Objet JSON attendu pour set-leverage OKX.")

        lever = _parse_okx_decimal_req(raw.get("lever"), "set_leverage.lever", strictly_positive=True)
        return cls(
            inst_id=_opt_str(raw, "instId").upper(),
            mgn_mode=_req_non_empty_str(raw, "mgnMode", "OkxSetLeverageResult").lower(),
            pos_side=_opt_str(raw, "posSide").lower(),
            lever=lever,
            raw=dict(raw),
        )


@dataclass(frozen=True, slots=True)
class OkxOrderMutationResult:
    """Réponse typée de `POST /api/v5/trade/order` et `POST /api/v5/trade/cancel-order`."""

    ord_id: str
    cl_ord_id: str
    tag: str
    s_code: str
    s_msg: str
    ts_ms: int | None
    raw: dict[str, Any]

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxOrderMutationResult:
        if not isinstance(raw, Mapping):
            raise OkxInvalidResponseError("Objet JSON attendu pour une mutation d'ordre OKX.")

        ord_id = _req_non_empty_str(raw, "ordId", "OkxOrderMutationResult")
        s_code = _opt_str(raw, "sCode") or "0"

        return cls(
            ord_id=ord_id,
            cl_ord_id=_opt_str(raw, "clOrdId"),
            tag=_opt_str(raw, "tag"),
            s_code=s_code,
            s_msg=_opt_str(raw, "sMsg"),
            ts_ms=_parse_okx_ts_ms_opt(raw.get("ts"), "order_mutation.ts"),
            raw=dict(raw),
        )


@dataclass(frozen=True, slots=True)
class OkxAlgoOrderMutationResult:
    """Réponse typée de `POST /api/v5/trade/amend-algos` et `POST /api/v5/trade/cancel-algos`."""

    algo_id: str
    algo_cl_ord_id: str
    req_id: str
    s_code: str
    s_msg: str
    raw: dict[str, Any]

    @classmethod
    def from_okx_dict(cls, raw: Mapping[str, Any]) -> OkxAlgoOrderMutationResult:
        if not isinstance(raw, Mapping):
            raise OkxInvalidResponseError("Objet JSON attendu pour une mutation d'ordre Algo OKX.")

        algo_id = _req_non_empty_str(raw, "algoId", "OkxAlgoOrderMutationResult")
        s_code = _opt_str(raw, "sCode") or "0"

        return cls(
            algo_id=algo_id,
            algo_cl_ord_id=_opt_str(raw, "algoClOrdId"),
            req_id=_opt_str(raw, "reqId"),
            s_code=s_code,
            s_msg=_opt_str(raw, "sMsg"),
            raw=dict(raw),
        )
