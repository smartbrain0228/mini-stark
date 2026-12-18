"""
execution/okx_account_preflight.py

Validation pré-vol en lecture seule d'un compte OKX V5 Demo avant toute future exécution
d'ordre SWAP (Mission STARK — OKX B2.4.2).

Responsabilités de `OkxAccountPreflightValidator` :
1. Vérifier que la passerelle fournie est strictement en mode DEMO simulé (`LIVE` interdit).
2. Vérifier la compatibilité du niveau de compte unifié OKX (`acctLv` dans `{'2', '3', '4'}` ;
   rejet explicite du mode Spot simple `'1'` ou de permissions API `read_only` sans `'trade'`).
3. Vérifier `posMode` (`net_mode` vs `long_short_mode`) et `tdMode` (`isolated` vs `cross`)
   sans **jamais** modifier automatiquement la configuration globale du compte OKX.
4. Vérifier la compatibilité de l'instrument SWAP (`state == 'live'`, `settle_ccy == margin_ccy`)
   et la conformité du levier demandé (`1 <= requested_leverage <= instrument.lever`),
   ainsi que les paramètres de levier retournés par `get_leverage_info`.
5. Vérifier la disponibilité effective de la marge USDT (`available_balance > 0` et
   `available_balance >= required_margin`).
6. Déterminer de façon déterministe les paramètres `posSide` requis pour l'ordre et pour `set_leverage`
   selon `net_mode` vs `long_short_mode` et `isolated` vs `cross`.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Final

from config.trading_mode import TradingEnvironment
from execution.okx_sizing_adapter import OkxSizingFloatError, OkxSizingResult
from market.okx_futures_gateway import (
    OkxFuturesGateway,
    OkxGatewayError,
    OkxLiveModeForbiddenError,
)
from market.okx_instruments import (
    OkxInvalidInstrumentError,
    OkxLeverageError,
    OkxSwapInstrument,
    parse_positive_decimal,
    validate_instrument_leverage,
)
from strategy.models import TradeSide

SUPPORTED_SWAP_ACCOUNT_LEVELS: Final[frozenset[str]] = frozenset({"2", "3", "4"})
SUPPORTED_POS_MODES: Final[frozenset[str]] = frozenset({"net_mode", "long_short_mode"})
SUPPORTED_TD_MODES: Final[frozenset[str]] = frozenset({"isolated", "cross"})


# ==============================================================================
# Hiérarchie d'exceptions pré-vol (Section 6 & 7)
# ==============================================================================


class OkxAccountPreflightError(OkxGatewayError, ValueError):
    """Erreur de base lors de la validation pré-vol du compte OKX Demo."""


class OkxIncompatibleAccountError(OkxAccountPreflightError):
    """Compte OKX incompatible avec le trading SWAP (ex. acctLv='1' ou clé API sans permission 'trade')."""


class OkxIncompatiblePositionModeError(OkxAccountPreflightError):
    """Mode de position (`posMode`) invalide, incohérent ou impossible à résoudre sans direction."""


class OkxIncompatibleMarginModeError(OkxAccountPreflightError):
    """Mode de marge (`tdMode`) invalide ou incompatible."""


class OkxIncompatibleInstrumentError(OkxAccountPreflightError):
    """Instrument SWAP indisponible ou incompatible avec la devise de marge du compte."""


class OkxInsufficientMarginError(OkxAccountPreflightError):
    """Marge disponible insuffisante sur le compte OKX Demo."""

    def __init__(
        self,
        message: str,
        *,
        currency: str,
        available_margin: Decimal | None,
        required_margin: Decimal | None = None,
    ) -> None:
        self.currency = currency
        self.available_margin = available_margin
        self.required_margin = required_margin
        super().__init__(message)


class OkxPreflightLeverageError(OkxAccountPreflightError, OkxLeverageError):
    """Levier demandé invalide, non autorisé par l'instrument ou incohérent avec le mode de compte."""


# ==============================================================================
# Résultat immuable de la validation pré-vol
# ==============================================================================


@dataclass(frozen=True, slots=True)
class OkxPreflightResult:
    """Paramètres résolus et validés en lecture seule pour une exécution OKX SWAP Demo."""

    uid: str
    acct_lv: str
    pos_mode: str
    td_mode: str
    inst_id: str
    margin_ccy: str
    available_margin: Decimal
    total_equity: Decimal | None
    required_margin: Decimal | None
    side: TradeSide | None
    entry_order_side: str | None
    exit_order_side: str | None
    order_pos_side: str
    leverage_pos_side: str | None
    requested_leverage: Decimal | None
    current_exchange_leverage: Decimal | None
    instrument_max_leverage: Decimal | None
    leverage_sync_required: bool


def _resolve_optional_side(side: TradeSide | str | None) -> TradeSide | None:
    if side is None:
        return None
    if isinstance(side, TradeSide):
        return side
    if isinstance(side, str):
        cleaned = side.strip().upper()
        if cleaned in ("BUY", "LONG"):
            return TradeSide.BUY
        if cleaned in ("SELL", "SHORT"):
            return TradeSide.SELL
    raise OkxIncompatiblePositionModeError(
        f"Sens de position invalide pour le pré-vol OKX : {side!r} ('BUY'/'LONG' ou 'SELL'/'SHORT' attendu)."
    )


# ==============================================================================
# Validateur Pré-Vol OkxAccountPreflightValidator (100 % Lecture Seule)
# ==============================================================================


class OkxAccountPreflightValidator:
    """
    Vérifie en lecture seule que le compte OKX Demo, la marge disponible, le mode de position,
    le mode de marge et le levier sont compatibles avec le contrat SWAP ciblé.
    Ne modifie jamais la configuration du compte OKX.
    """

    def __init__(
        self,
        *,
        margin_ccy: str = "USDT",
        require_trade_permission: bool = True,
    ) -> None:
        clean_ccy = (margin_ccy or "").strip().upper()
        if not clean_ccy:
            raise OkxAccountPreflightError("La devise de marge 'margin_ccy' ne peut pas être vide.")
        self._margin_ccy = clean_ccy
        self._require_trade_permission = bool(require_trade_permission)

    @property
    def margin_ccy(self) -> str:
        return self._margin_ccy

    async def validate(
        self,
        *,
        gateway: OkxFuturesGateway,
        instrument: OkxSwapInstrument,
        td_mode: str,
        sizing: OkxSizingResult | None = None,
        side: TradeSide | str | None = None,
        requested_leverage: Decimal | str | int | None = None,
        required_margin: Decimal | str | int | None = None,
        expected_pos_mode: str | None = None,
        inspect_leverage_info: bool = True,
    ) -> OkxPreflightResult:
        """
        Exécute la séquence complète de contrôle pré-vol en lecture seule :
        1. Contrôle Demo / Anti-LIVE de la passerelle.
        2. Compatibilité de l'instrument SWAP (`live` et `settle_ccy == margin_ccy`).
        3. Validation de `td_mode`, `requested_leverage` et `required_margin` (zéro `float`).
        4. Lecture de `get_account_config()` : vérification `acctLv`, permissions et `posMode`.
        5. Résolution déterministe de `order_pos_side` et `leverage_pos_side`.
        6. Lecture de `get_account_balance(margin_ccy)` : vérification de la marge disponible.
        7. Lecture optionnelle de `get_leverage_info()` : inspection du levier courant sans mutation.
        """
        # 1. Verrouillage passerelle DEMO
        if not isinstance(gateway, OkxFuturesGateway):
            raise OkxAccountPreflightError(
                f"Instance OkxFuturesGateway requise (reçu : {type(gateway).__name__})."
            )
        if gateway.environment == TradingEnvironment.LIVE or gateway.is_demo is False:
            raise OkxLiveModeForbiddenError(
                "SÉCURITÉ ABORT : OkxAccountPreflightValidator refuse toute passerelle en mode LIVE."
            )
        if (
            gateway.environment is not TradingEnvironment.DEMO
            or gateway.is_demo is not True
            or gateway.simulated_trading is not True
        ):
            raise OkxAccountPreflightError(
                "Passerelle OKX non conforme au mode DEMO simulé pour le contrôle pré-vol."
            )

        # 2. Validation de l'instrument SWAP
        if not isinstance(instrument, OkxSwapInstrument):
            raise OkxIncompatibleInstrumentError(
                f"Instance OkxSwapInstrument attendue (reçu : {type(instrument).__name__})."
            )
        if not instrument.is_live:
            raise OkxIncompatibleInstrumentError(
                f"L'instrument '{instrument.inst_id}' n'est pas ouvert au trading (state='{instrument.state}')."
            )
        if instrument.settle_ccy != self._margin_ccy:
            raise OkxIncompatibleInstrumentError(
                f"Incompatibilité de devise de règlement sur '{instrument.inst_id}' : "
                f"settleCcy='{instrument.settle_ccy}' alors que le compte pré-vol exige '{self._margin_ccy}'."
            )

        # 3. Validation de tdMode et cohérence éventuelle avec OkxSizingResult
        if not isinstance(td_mode, str) or td_mode.strip().lower() not in SUPPORTED_TD_MODES:
            raise OkxIncompatibleMarginModeError(
                f"tdMode invalide '{td_mode!r}' : attendu 'isolated' ou 'cross'."
            )
        clean_td_mode = td_mode.strip().lower()

        if isinstance(requested_leverage, float):
            raise OkxSizingFloatError("Type 'float' interdit pour 'requested_leverage' dans le pré-vol OKX.")
        if isinstance(required_margin, float):
            raise OkxSizingFloatError("Type 'float' interdit pour 'required_margin' dans le pré-vol OKX.")

        if sizing is not None:
            if not isinstance(sizing, OkxSizingResult):
                raise OkxAccountPreflightError(
                    f"'sizing' doit être une instance de OkxSizingResult (reçu : {type(sizing).__name__})."
                )
            if sizing.inst_id != instrument.inst_id:
                raise OkxIncompatibleInstrumentError(
                    f"Incohérence d'instrument entre sizing ('{sizing.inst_id}') et instrument ('{instrument.inst_id}')."
                )
            resolved_side = sizing.side
            if side is not None and _resolve_optional_side(side) != resolved_side:
                raise OkxIncompatiblePositionModeError(
                    "Incohérence entre 'side' et 'sizing.side' lors du pré-vol OKX."
                )
            resolved_req_lev: Decimal | None = sizing.effective_leverage
            if requested_leverage is not None:
                passed_lev = parse_positive_decimal(
                    requested_leverage,
                    "requested_leverage",
                    error_cls=OkxPreflightLeverageError,
                )
                if passed_lev != resolved_req_lev:
                    raise OkxPreflightLeverageError(
                        f"Incohérence entre requested_leverage ({passed_lev}) et sizing.effective_leverage ({resolved_req_lev})."
                    )
            resolved_req_margin: Decimal | None = (
                parse_positive_decimal(required_margin, "required_margin", error_cls=OkxAccountPreflightError)
                if required_margin is not None
                else sizing.required_margin_quote
            )
        else:
            resolved_side = _resolve_optional_side(side)
            resolved_req_lev = (
                parse_positive_decimal(
                    requested_leverage,
                    "requested_leverage",
                    error_cls=OkxPreflightLeverageError,
                )
                if requested_leverage is not None
                else None
            )
            resolved_req_margin = (
                parse_positive_decimal(
                    required_margin,
                    "required_margin",
                    error_cls=OkxAccountPreflightError,
                )
                if required_margin is not None
                else None
            )

        # Contrôle du levier demandé contre instrument.lever
        if resolved_req_lev is not None:
            try:
                validate_instrument_leverage(
                    instrument,
                    resolved_req_lev,
                    require_lever_defined=True,
                )
            except (OkxLeverageError, OkxInvalidInstrumentError) as exc:
                raise OkxPreflightLeverageError(str(exc)) from exc

        # 4. Inspection de la configuration du compte OKX (GET /api/v5/account/config)
        acct_cfg = await gateway.get_account_config()
        acct_lv = str(acct_cfg.get("acct_lv", "")).strip()
        pos_mode = str(acct_cfg.get("pos_mode", "")).strip().lower()
        perm_raw = str(acct_cfg.get("perm", "")).strip()
        uid = str(acct_cfg.get("uid", "")).strip()

        if acct_lv not in SUPPORTED_SWAP_ACCOUNT_LEVELS:
            raise OkxIncompatibleAccountError(
                f"Niveau de compte OKX incompatible avec les contrats SWAP : acctLv='{acct_lv}' "
                f"(attendu l'un de {sorted(SUPPORTED_SWAP_ACCOUNT_LEVELS)} : Single/Multi-currency ou Portfolio margin)."
            )

        if self._require_trade_permission and perm_raw:
            perms = {p.strip().lower() for p in perm_raw.split(",") if p.strip()}
            if "trade" not in perms:
                raise OkxIncompatibleAccountError(
                    f"La clé API OKX Demo ne dispose pas de la permission 'trade' (perm='{perm_raw}')."
                )

        if pos_mode not in SUPPORTED_POS_MODES:
            raise OkxIncompatiblePositionModeError(
                f"Mode de position OKX non supporté : posMode='{pos_mode}' "
                f"(attendu 'net_mode' ou 'long_short_mode')."
            )

        if expected_pos_mode is not None:
            clean_expected_pm = expected_pos_mode.strip().lower()
            if clean_expected_pm != pos_mode:
                raise OkxIncompatiblePositionModeError(
                    f"Incompatibilité posMode (aucune modification automatique effectuée) : "
                    f"compte configuré en '{pos_mode}' alors que '{clean_expected_pm}' est attendu."
                )

        # 5. Résolution déterministe des paramètres posSide selon net_mode vs long_short_mode
        entry_order_side: str | None = None
        exit_order_side: str | None = None
        if resolved_side is not None:
            if resolved_side == TradeSide.BUY:
                entry_order_side = "buy"
                exit_order_side = "sell"
            else:
                entry_order_side = "sell"
                exit_order_side = "buy"

        if pos_mode == "net_mode":
            order_pos_side = "net"
            leverage_pos_side: str | None = None
        else:
            # long_short_mode : posSide 'long' ou 'short' obligatoire selon le sens de la position
            if resolved_side is None:
                raise OkxIncompatiblePositionModeError(
                    "En mode 'long_short_mode', le sens de la position ('side' ou 'sizing') est obligatoire "
                    "pour déterminer 'posSide' ('long' ou 'short')."
                )
            order_pos_side = "long" if resolved_side == TradeSide.BUY else "short"
            leverage_pos_side = order_pos_side if clean_td_mode == "isolated" else None

        # 6. Inspection de la marge USDT disponible (GET /api/v5/account/balance)
        bal = await gateway.get_account_balance(self._margin_ccy)
        avail_margin = bal.get("available_balance")
        total_eq = bal.get("total_equity")

        if avail_margin is None or not isinstance(avail_margin, Decimal) or avail_margin <= Decimal("0"):
            raise OkxInsufficientMarginError(
                f"Marge disponible {self._margin_ccy} nulle ou absente sur le compte OKX Demo (reçu : {avail_margin!r}).",
                currency=self._margin_ccy,
                available_margin=avail_margin if isinstance(avail_margin, Decimal) else None,
                required_margin=resolved_req_margin,
            )

        if resolved_req_margin is not None and avail_margin < resolved_req_margin:
            raise OkxInsufficientMarginError(
                f"Marge disponible {self._margin_ccy} insuffisante ({avail_margin} < {resolved_req_margin} requis) "
                f"pour '{instrument.inst_id}'.",
                currency=self._margin_ccy,
                available_margin=avail_margin,
                required_margin=resolved_req_margin,
            )

        # 7. Vérification en lecture seule des paramètres de levier associés (GET /api/v5/account/leverage-info)
        current_ex_lev: Decimal | None = None
        leverage_sync_required = False

        if inspect_leverage_info and resolved_req_lev is not None:
            lev_entries = await gateway.get_leverage_info(
                inst_id=instrument.inst_id,
                mgn_mode=clean_td_mode,
            )
            if not lev_entries:
                raise OkxPreflightLeverageError(
                    f"Aucune information de levier retournée par OKX pour '{instrument.inst_id}' ({clean_td_mode})."
                )

            matched_entry = None
            if pos_mode == "long_short_mode" and clean_td_mode == "isolated":
                for entry in lev_entries:
                    if entry.pos_side == order_pos_side:
                        matched_entry = entry
                        break
                if matched_entry is None:
                    raise OkxPreflightLeverageError(
                        f"Paramètre de levier '{order_pos_side}' introuvable dans leverage-info sur "
                        f"'{instrument.inst_id}' en mode isolated + long_short_mode."
                    )
            else:
                for entry in lev_entries:
                    if entry.pos_side in ("net", "", order_pos_side):
                        matched_entry = entry
                        break
                if matched_entry is None:
                    matched_entry = lev_entries[0]

            current_ex_lev = matched_entry.lever
            if instrument.lever is not None and current_ex_lev > instrument.lever:
                raise OkxPreflightLeverageError(
                    f"Levier courant retourné par OKX ({current_ex_lev}) incohérent avec le plafond "
                    f"de l'instrument ({instrument.lever}) sur '{instrument.inst_id}'."
                )
            leverage_sync_required = current_ex_lev != resolved_req_lev

        return OkxPreflightResult(
            uid=uid,
            acct_lv=acct_lv,
            pos_mode=pos_mode,
            td_mode=clean_td_mode,
            inst_id=instrument.inst_id,
            margin_ccy=self._margin_ccy,
            available_margin=avail_margin,
            total_equity=total_eq if isinstance(total_eq, Decimal) else None,
            required_margin=resolved_req_margin,
            side=resolved_side,
            entry_order_side=entry_order_side,
            exit_order_side=exit_order_side,
            order_pos_side=order_pos_side,
            leverage_pos_side=leverage_pos_side,
            requested_leverage=resolved_req_lev,
            current_exchange_leverage=current_ex_lev,
            instrument_max_leverage=instrument.lever,
            leverage_sync_required=leverage_sync_required,
        )
