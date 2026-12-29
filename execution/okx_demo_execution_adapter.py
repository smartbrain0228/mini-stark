"""
execution/okx_demo_execution_adapter.py

Implémentation OKX Demo complète de `ExchangeExecutionInterface`.

Réutilise sans duplication les briques OKX validées :
- `OkxFuturesGateway` (REST V5 Demo verrouillé + `OkxSwapInstrumentCache`)
- `OkxRiskSizingAdapter` (conversion contrats SWAP `Decimal`, `LotRoundingMode.DOWN`, `tickSz`)
- `OkxAccountPreflightValidator` (contrôle pré-vol en lecture seule)
- `OkxExecutionLifecycleService` (persistance SQLite pré-envoi `CREATED`, machine à états, `UNKNOWN` sans retry)
- `OkxPrivateWebSocketClient` (flux temps réel `account`, `positions`, `orders` + resynchronisation REST complémentaire)

Aucun champ ou format Bybit (`retCode`, `retMsg`, `positionIdx`) n'est utilisé :
toutes les opérations reposent exclusivement sur les modèles `Decimal` et codes `s_code` OKX V5.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal
import logging
import time
from typing import Any
from uuid import uuid4

from config.trading_mode import TradingEnvironment
from execution.exchange_interface import (
    ExchangeAccountSnapshot,
    ExchangeClosePositionResult,
    ExchangeConditionalMutationOutcome,
    ExchangeConditionalOrderSnapshot,
    ExchangeExecutionInterface,
    ExchangeExecutionSummary,
    ExchangeHealthSnapshot,
    ExchangeLeverageSyncResult,
    ExchangeOrderMutationOutcome,
    ExchangeOrderSubmissionResult,
    ExchangePositionSnapshot,
    ExchangePreflightReport,
    ExchangeReconciliationOutcome,
)
from execution.okx_account_preflight import OkxAccountPreflightValidator
from execution.okx_sizing_adapter import (
    DEFAULT_CONSERVATIVE_PRICE_POLICY,
    OkxRiskSizingAdapter,
    OkxSizingResult,
    generate_okx_attach_algo_cl_ord_id,
    generate_okx_cl_ord_id,
    validate_okx_client_id,
)
from market.okx_execution_lifecycle_service import (
    OkxExecutionLifecycleService,
    OrderExecutionIntegrationResult,
)
from market.okx_futures_gateway import (
    OkxFuturesGateway,
    OkxNetworkError,
    OkxTimeoutError,
)
from market.okx_instruments import (
    LotRoundingMode,
    OkxOrderSizingType,
    OkxSwapInstrument,
    PriceRoundingMode,
    base_quantity_to_contracts,
    contracts_to_base_quantity,
    normalize_price_to_tick,
    parse_positive_decimal,
    parse_strict_decimal,
    validate_contract_quantity,
)
from market.okx_models import ms_to_utc_datetime
from market.okx_order_lifecycle import OkxOrderStateMachine, OrderLifecycleState
from market.okx_private_ws import OkxPrivateWebSocketClient
from market.okx_reconciliation import aggregate_order_fills
from strategy.models import TradePlan, TradeSide

logger = logging.getLogger(__name__)


class OkxDemoAdapterError(RuntimeError):
    """Erreur de validation, de corrélation ou de séquencement de l'adaptateur OKX Demo."""


def _to_strict_decimal(val: Decimal | str | int, field_name: str) -> Decimal:
    if isinstance(val, float):
        raise OkxDemoAdapterError(
            f"Type 'float' interdit pour '{field_name}' dans OkxDemoExecutionAdapter (Decimal, str ou int requis)."
        )
    return parse_strict_decimal(val, field_name, error_cls=OkxDemoAdapterError)


def _normalize_trade_side_opt(side: TradeSide | str | None) -> TradeSide | None:
    if side is None:
        return None
    if isinstance(side, TradeSide):
        return side
    cleaned = str(side).strip().upper()
    if cleaned in ("BUY", "LONG"):
        return TradeSide.BUY
    if cleaned in ("SELL", "SHORT"):
        return TradeSide.SELL
    raise OkxDemoAdapterError(f"Sens de position invalide : {side!r}")


@dataclass(frozen=True, slots=True)
class OkxOrderIntent:
    """Intention immuable et corrélée avant sa persistance SQLite pré-envoi."""

    exchange: str
    trading_mode: str
    slot_id: str
    client_trade_uid: str
    internal_uid: str
    inst_id: str
    side: str
    pos_side: str
    td_mode: str
    ord_type: str
    contracts: Decimal
    price: Decimal | None
    cl_ord_id: str
    attach_algo_cl_ord_id: str
    algo_id: str = ""
    order_role: str = "entry"

    def __post_init__(self) -> None:
        for name in (
            "exchange",
            "trading_mode",
            "slot_id",
            "client_trade_uid",
            "internal_uid",
            "inst_id",
            "side",
            "pos_side",
            "td_mode",
            "ord_type",
            "cl_ord_id",
        ):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise OkxDemoAdapterError(f"{name} est obligatoire dans OkxOrderIntent.")
        if self.exchange.upper() != "OKX" or self.trading_mode.lower() != TradingEnvironment.DEMO.value:
            raise OkxDemoAdapterError("L'adaptateur est strictement limité à OKX DEMO.")
        if self.side.lower() not in ("buy", "sell"):
            raise OkxDemoAdapterError("side doit être 'buy' ou 'sell'.")
        if self.contracts <= Decimal("0"):
            raise OkxDemoAdapterError("contracts doit être strictement positif.")
        if self.price is not None and self.price <= Decimal("0"):
            raise OkxDemoAdapterError("price doit être strictement positif.")
        validate_okx_client_id(self.cl_ord_id, field_name="clOrdId")
        if self.attach_algo_cl_ord_id:
            validate_okx_client_id(self.attach_algo_cl_ord_id, field_name="attachAlgoClOrdId")


@dataclass(frozen=True, slots=True)
class OkxAdapterSubmission:
    intent: OkxOrderIntent
    lifecycle: OrderExecutionIntegrationResult
    submitted: bool
    s_code: str = "0"
    s_msg: str = ""


@dataclass(frozen=True, slots=True)
class OkxAdapterReconciliation:
    internal_uid: str
    found: bool
    lifecycle: OrderExecutionIntegrationResult | None
    source: str


class OkxDemoExecutionAdapter(ExchangeExecutionInterface):
    """
    Adaptateur d'exécution OKX Demo complet implémentant `ExchangeExecutionInterface`.
    Coordonne sizing Decimal, preflight, synchronisation du levier, persistance SQLite
    pré-envoi (`CREATED`), soumission unique, ordres conditionnels SL/TP, clôture
    `reduceOnly`, WebSocket privé et réconciliation REST complémentaire.
    """

    def __init__(
        self,
        *,
        gateway: OkxFuturesGateway,
        lifecycle: OkxExecutionLifecycleService,
        preflight: OkxAccountPreflightValidator | None = None,
        sizing_adapter: OkxRiskSizingAdapter | None = None,
        private_ws: OkxPrivateWebSocketClient | None = None,
        default_td_mode: str = "isolated",
        price_cache: Any | None = None,
        max_entry_slippage_pct: Decimal | float | str | None = None,
        max_price_age_ms: int = 15_000,
    ) -> None:
        if (
            gateway.environment != TradingEnvironment.DEMO
            or not gateway.is_demo
            or not gateway.simulated_trading
        ):
            raise OkxDemoAdapterError("Passerelle non conforme à OKX DEMO simulé.")
        if lifecycle.trading_mode != TradingEnvironment.DEMO.value or lifecycle.exchange != "OKX":
            raise OkxDemoAdapterError("Service lifecycle hors périmètre OKX DEMO.")

        clean_td = (default_td_mode or "isolated").strip().lower()
        if clean_td not in ("isolated", "cross"):
            raise OkxDemoAdapterError(f"default_td_mode invalide : {default_td_mode!r}")

        if max_entry_slippage_pct is None:
            from config.settings import MAX_ENTRY_SLIPPAGE_PCT

            resolved_slippage = Decimal(str(MAX_ENTRY_SLIPPAGE_PCT))
        else:
            resolved_slippage = _to_strict_decimal(max_entry_slippage_pct, "max_entry_slippage_pct")
        if not resolved_slippage.is_finite() or resolved_slippage <= Decimal("0"):
            raise OkxDemoAdapterError(
                f"max_entry_slippage_pct invalide : {max_entry_slippage_pct!r} (doit être fini et > 0)."
            )

        self._gateway = gateway
        self._lifecycle = lifecycle
        self._preflight = preflight or OkxAccountPreflightValidator()
        self._sizing = sizing_adapter or OkxRiskSizingAdapter()
        self._default_td_mode = clean_td
        self._private_ws: OkxPrivateWebSocketClient | None = None
        self._price_cache = price_cache
        self._max_entry_slippage_pct = resolved_slippage
        self._max_price_age_ms = max(1, int(max_price_age_ms))

        # Index mémoire léger (inst_id -> dernier attachAlgoClOrdId) facilitant la résolution SL/TP
        self._tracked_algo_cl_ids: dict[str, str] = {}

        if private_ws is not None:
            self.attach_private_ws(private_ws)

    # --------------------------------------------------------------------------
    # Propriétés d'identité & Accesseurs composants
    # --------------------------------------------------------------------------

    @property
    def exchange_name(self) -> str:
        return "OKX"

    @property
    def environment(self) -> TradingEnvironment:
        return TradingEnvironment.DEMO

    @property
    def is_demo(self) -> bool:
        return True

    @property
    def default_td_mode(self) -> str:
        return self._default_td_mode

    @property
    def gateway(self) -> OkxFuturesGateway:
        return self._gateway

    @property
    def lifecycle(self) -> OkxExecutionLifecycleService:
        return self._lifecycle

    @property
    def preflight_validator(self) -> OkxAccountPreflightValidator:
        return self._preflight

    @property
    def sizing_adapter(self) -> OkxRiskSizingAdapter:
        return self._sizing

    @property
    def private_ws(self) -> OkxPrivateWebSocketClient | None:
        return self._private_ws

    def attach_private_ws(self, private_ws: OkxPrivateWebSocketClient) -> None:
        """Connecte une instance `OkxPrivateWebSocketClient` Demo à l'adaptateur et à sa réconciliation."""
        if not private_ws.is_demo or private_ws.environment != TradingEnvironment.DEMO:
            raise OkxDemoAdapterError("Seul un WebSocket privé OKX DEMO peut être raccordé.")
        self._private_ws = private_ws
        if private_ws._lifecycle is None:
            private_ws._lifecycle = self._lifecycle
        if private_ws._gateway is None:
            private_ws._gateway = self._gateway
        if private_ws._on_reconnect_resync is None:
            private_ws._on_reconnect_resync = self.reconcile_pending_orders

    # --------------------------------------------------------------------------
    # 1. Initialisation, Santé & Fermeture
    # --------------------------------------------------------------------------

    async def initialize(
        self,
        *,
        refresh_instruments: bool = True,
        start_private_ws: bool = False,
        ws_ready_timeout_sec: float = 10.0,
    ) -> None:
        await self._gateway.initialize()
        if refresh_instruments:
            instruments = await self._gateway.fetch_swap_instruments()
            for inst in instruments:
                self._lifecycle.register_instrument(inst)
        await self._lifecycle.initialize_and_restore()
        if start_private_ws and self._private_ws is not None:
            await self._private_ws.start(wait_ready_timeout=ws_ready_timeout_sec)

    async def close(self) -> None:
        if self._private_ws is not None:
            await self._private_ws.stop()
        await self._lifecycle.close()
        await self._gateway.close()

    async def check_health(self) -> ExchangeHealthSnapshot:
        ws_conn = bool(self._private_ws.is_connected) if self._private_ws is not None else False
        ws_auth = bool(self._private_ws.is_authenticated) if self._private_ws is not None else False
        try:
            srv = await self._gateway.get_server_time()
            return ExchangeHealthSnapshot(
                exchange="OKX",
                environment=TradingEnvironment.DEMO,
                is_demo=True,
                reachable=True,
                server_time_ms=int(srv["ts_ms"]),
                server_iso_utc=str(srv["iso_utc"]),
                private_ws_connected=ws_conn,
                private_ws_authenticated=ws_auth,
                error_message=None,
            )
        except Exception as exc:
            return ExchangeHealthSnapshot(
                exchange="OKX",
                environment=TradingEnvironment.DEMO,
                is_demo=True,
                reachable=False,
                private_ws_connected=ws_conn,
                private_ws_authenticated=ws_auth,
                error_message=str(exc),
            )

    async def _resolve_registered_instrument(self, symbol_or_inst_id: str) -> OkxSwapInstrument:
        inst = await self._gateway.get_swap_instrument(symbol_or_inst_id)
        self._lifecycle.register_instrument(inst)
        return inst

    # --------------------------------------------------------------------------
    # 2. Validation pré-vol & Synchronisation du levier
    # --------------------------------------------------------------------------

    async def validate_preflight(
        self,
        *,
        symbol: str,
        side: TradeSide | str | None = None,
        requested_leverage: Decimal | str | int | None = None,
        required_margin: Decimal | str | int | None = None,
        td_mode: str | None = None,
    ) -> ExchangePreflightReport:
        inst = await self._resolve_registered_instrument(symbol)
        resolved_td = (td_mode or self._default_td_mode).strip().lower()
        res = await self._preflight.validate(
            gateway=self._gateway,
            instrument=inst,
            td_mode=resolved_td,
            side=side,
            requested_leverage=requested_leverage,
            required_margin=required_margin,
            inspect_leverage_info=(requested_leverage is not None),
        )
        return ExchangePreflightReport(
            exchange="OKX",
            environment=TradingEnvironment.DEMO,
            inst_id=res.inst_id,
            acct_lv=res.acct_lv,
            pos_mode=res.pos_mode,
            td_mode=res.td_mode,
            margin_ccy=res.margin_ccy,
            available_margin=res.available_margin,
            total_equity=res.total_equity,
            required_margin=res.required_margin,
            order_pos_side=res.order_pos_side,
            leverage_pos_side=res.leverage_pos_side,
            requested_leverage=res.requested_leverage,
            current_exchange_leverage=res.current_exchange_leverage,
            instrument_max_leverage=res.instrument_max_leverage,
            leverage_sync_required=res.leverage_sync_required,
        )

    async def sync_leverage(
        self,
        *,
        symbol: str,
        leverage: Decimal | str | int,
        side: TradeSide | str | None = None,
        td_mode: str | None = None,
    ) -> ExchangeLeverageSyncResult:
        lev_dec = _to_strict_decimal(leverage, "leverage")
        inst = await self._resolve_registered_instrument(symbol)
        resolved_td = (td_mode or self._default_td_mode).strip().lower()

        preflight = await self._preflight.validate(
            gateway=self._gateway,
            instrument=inst,
            td_mode=resolved_td,
            side=side,
            requested_leverage=lev_dec,
            inspect_leverage_info=True,
        )
        if not preflight.leverage_sync_required:
            return ExchangeLeverageSyncResult(
                inst_id=inst.inst_id,
                td_mode=resolved_td,
                pos_side=preflight.leverage_pos_side,
                previous_leverage=preflight.current_exchange_leverage,
                applied_leverage=lev_dec,
                synced=True,
                changed=False,
            )

        applied = await self._gateway.set_leverage(
            inst_id=inst.inst_id,
            lever=lev_dec,
            mgn_mode=resolved_td,
            pos_side=preflight.leverage_pos_side,
            instrument=inst,
        )
        return ExchangeLeverageSyncResult(
            inst_id=inst.inst_id,
            td_mode=resolved_td,
            pos_side=preflight.leverage_pos_side,
            previous_leverage=preflight.current_exchange_leverage,
            applied_leverage=applied.lever,
            synced=True,
            changed=True,
        )

    # --------------------------------------------------------------------------
    # API B2.4.3 préservée (`build_intent`, `submit`, `reconcile`, `has_active_order_for_slot`)
    # --------------------------------------------------------------------------

    @staticmethod
    def build_intent(
        *,
        instrument: OkxSwapInstrument,
        sizing: OkxSizingResult,
        slot_id: str,
        client_trade_uid: str,
        internal_uid: str | None = None,
        pos_side: str,
        td_mode: str,
        algo_id: str = "",
        order_role: str = "entry",
    ) -> OkxOrderIntent:
        if sizing.inst_id != instrument.inst_id:
            raise OkxDemoAdapterError("Instrument et sizing ne correspondent pas.")
        if sizing.client_trade_uid and sizing.client_trade_uid != client_trade_uid:
            raise OkxDemoAdapterError("client_trade_uid différent du sizing.")
        return OkxOrderIntent(
            exchange="OKX",
            trading_mode="demo",
            slot_id=slot_id,
            client_trade_uid=client_trade_uid,
            internal_uid=internal_uid or f"okx-demo-{uuid4().hex}",
            inst_id=instrument.inst_id,
            side="buy" if sizing.side.value.upper() == "BUY" else "sell",
            pos_side=pos_side,
            td_mode=td_mode,
            ord_type=sizing.order_type.value.lower(),
            contracts=sizing.contracts,
            price=(
                sizing.normalized_entry_price
                if sizing.order_type.value.lower() != "market"
                else None
            ),
            cl_ord_id=sizing.cl_ord_id,
            attach_algo_cl_ord_id=sizing.attach_algo_cl_ord_id,
            algo_id=algo_id,
            order_role=order_role,
        )

    async def _resolve_current_market_price(
        self,
        instrument: OkxSwapInstrument,
    ) -> tuple[Decimal | None, str | None]:
        """
        Récupère le dernier prix marché frais depuis PriceCache, sinon via le ticker OKX
        si la passerelle expose `get_ticker`. Rejette tout prix absent, périmé ou invalide.
        """
        # 1. PriceCache (essai par inst_id puis par paire normalisée base+quote).
        if self._price_cache is not None and hasattr(self._price_cache, "get_price"):
            candidate_symbols = [
                instrument.inst_id,
                f"{instrument.base_ccy}{instrument.quote_ccy}",
            ]
            saw_stale_entry = False
            for sym in candidate_symbols:
                raw_entry = self._price_cache.get_price(sym, market_type="FUTURES")
                if raw_entry is not None:
                    fresh_entry = self._price_cache.get_price(
                        sym,
                        market_type="FUTURES",
                        max_age_ms=self._max_price_age_ms,
                    )
                    if fresh_entry is None:
                        saw_stale_entry = True
                        continue
                    try:
                        px = Decimal(str(fresh_entry.last))
                    except Exception:
                        return None, "Prix PriceCache invalide."
                    if not px.is_finite() or px <= Decimal("0"):
                        return None, "Prix PriceCache non positif ou non fini."
                    return px, None
            if saw_stale_entry:
                # Tentative de secours uniquement via ticker OKX si disponible, sinon rejet explicite.
                if not hasattr(self._gateway, "get_ticker"):
                    return None, "Prix PriceCache obsolète et aucun ticker OKX de secours disponible."

        # 2. Fallback ticker OKX si exposé par la passerelle.
        if hasattr(self._gateway, "get_ticker"):
            try:
                ticker = await self._gateway.get_ticker(inst_id=instrument.inst_id)
            except Exception as exc:
                return None, f"Échec de lecture du ticker OKX : {exc}"
            raw_last = None
            raw_ts_ms = None
            if isinstance(ticker, dict):
                raw_last = ticker.get("last")
                raw_ts_ms = ticker.get("ts_ms")
            else:
                raw_last = getattr(ticker, "last", None)
                raw_ts_ms = getattr(ticker, "ts_ms", None)
            if raw_last is None:
                return None, "Ticker OKX sans champ 'last'."
            if raw_ts_ms is not None:
                try:
                    ts_ms = int(raw_ts_ms)
                except (TypeError, ValueError):
                    return None, "Timestamp du ticker OKX invalide."
                if ts_ms <= 0:
                    return None, "Timestamp du ticker OKX invalide."
                age_ms = int(time.time() * 1000) - ts_ms
                if age_ms > self._max_price_age_ms:
                    return None, f"Ticker OKX obsolète ({age_ms}ms > {self._max_price_age_ms}ms)."
            try:
                px = Decimal(str(raw_last))
            except Exception:
                return None, "Prix du ticker OKX invalide."
            if not px.is_finite() or px <= Decimal("0"):
                return None, "Prix du ticker OKX non positif ou non fini."
            return px, None

        return None, "Prix courant indisponible (PriceCache vide/absent et ticker OKX indisponible)."

    async def _enforce_entry_slippage_guard(
        self,
        *,
        intent: OkxOrderIntent,
        instrument: OkxSwapInstrument,
        sizing: OkxOrderSizingResult,
    ) -> None:
        """
        Contrôle juste avant le POST d'un ordre MARKET :
        slippage_pct = abs(current_price - planned_entry_price) / planned_entry_price * 100
        Règle de borne documentée : slippage_pct <= max_entry_slippage_pct => ACCEPTED ;
        strictement supérieur => REJECTED (aucun POST envoyé).
        """
        if intent.ord_type != "market":
            return

        raw_planned = getattr(sizing, "normalized_entry_price", None)
        if raw_planned is None:
            raw_planned = intent.price
        try:
            planned_price = Decimal(str(raw_planned)) if raw_planned is not None else Decimal("0")
        except Exception:
            planned_price = Decimal("0")

        if not planned_price.is_finite() or planned_price <= Decimal("0"):
            logger.warning(
                "[OKX Slippage] inst=%s side=%s planned=%r current=N/A slippage_pct=N/A max_pct=%s decision=REJECTED reason=%s",
                instrument.inst_id,
                intent.side,
                raw_planned,
                self._max_entry_slippage_pct,
                "Prix d'entrée prévu invalide",
            )
            raise OkxDemoAdapterError(
                "SLIPPAGE_REJECTED : prix d'entrée prévu invalide (nul, négatif ou non fini)."
            )

        current_price, fetch_err = await self._resolve_current_market_price(instrument)
        if current_price is None:
            reason = fetch_err or "Prix courant indisponible."
            logger.warning(
                "[OKX Slippage] inst=%s side=%s planned=%s current=N/A slippage_pct=N/A max_pct=%s decision=REJECTED reason=%s",
                instrument.inst_id,
                intent.side,
                planned_price,
                self._max_entry_slippage_pct,
                reason,
            )
            raise OkxDemoAdapterError(f"SLIPPAGE_REJECTED : {reason}")

        slippage_pct = (
            abs(current_price - planned_price) / planned_price * Decimal("100")
        )
        if slippage_pct > self._max_entry_slippage_pct:
            reason = (
                f"Slippage {slippage_pct:.4f}% > seuil autorisé {self._max_entry_slippage_pct}%."
            )
            logger.warning(
                "[OKX Slippage] inst=%s side=%s planned=%s current=%s slippage_pct=%.4f%% max_pct=%s decision=REJECTED reason=%s",
                instrument.inst_id,
                intent.side,
                planned_price,
                current_price,
                slippage_pct,
                self._max_entry_slippage_pct,
                reason,
            )
            raise OkxDemoAdapterError(f"SLIPPAGE_REJECTED : {reason}")

        logger.info(
            "[OKX Slippage] inst=%s side=%s planned=%s current=%s slippage_pct=%.4f%% max_pct=%s decision=ACCEPTED reason=OK",
            instrument.inst_id,
            intent.side,
            planned_price,
            current_price,
            slippage_pct,
            self._max_entry_slippage_pct,
        )

    async def submit(
        self,
        *,
        intent: OkxOrderIntent,
        instrument: OkxSwapInstrument,
        sizing: OkxSizingResult,
        preflight_result: Any | None = None,
        attach_sl_tp: bool = True,
    ) -> OkxAdapterSubmission:
        """Persiste d'abord (`CREATED` dans SQLite), puis soumet au maximum une fois pour cette identité."""
        if intent.inst_id != instrument.inst_id or sizing.cl_ord_id != intent.cl_ord_id:
            raise OkxDemoAdapterError("Intention, instrument et sizing incohérents.")

        self._lifecycle.register_instrument(instrument)

        if preflight_result is None:
            preflight_result = await self._preflight.validate(
                gateway=self._gateway,
                instrument=instrument,
                td_mode=intent.td_mode,
                sizing=sizing,
                side=intent.side,
                requested_leverage=sizing.effective_leverage,
                required_margin=sizing.required_margin_quote,
            )
        if preflight_result is not None and hasattr(preflight_result, "order_pos_side"):
            intent = replace(intent, pos_side=str(preflight_result.order_pos_side))

        if getattr(preflight_result, "leverage_sync_required", False):
            await self._gateway.set_leverage(
                inst_id=instrument.inst_id,
                lever=sizing.effective_leverage,
                mgn_mode=intent.td_mode,
                pos_side=getattr(preflight_result, "leverage_pos_side", None),
                instrument=instrument,
            )

        existing = await self._lifecycle.repository.get_order_checkpoint_by_client_id(
            inst_id=intent.inst_id,
            cl_ord_id=intent.cl_ord_id,
            trading_mode="demo",
            exchange="OKX",
        )
        if existing is not None:
            snap = OkxOrderStateMachine.from_checkpoint(existing, instrument=instrument).snapshot()
            if (
                snap.identity.slot_id != intent.slot_id
                or snap.identity.client_trade_uid != intent.client_trade_uid
            ):
                raise OkxDemoAdapterError(
                    "Collision de corrélation : clOrdId déjà lié à un autre slot/trade."
                )
            return OkxAdapterSubmission(
                intent=intent,
                lifecycle=OrderExecutionIntegrationResult(
                    internal_uid=snap.identity.internal_uid,
                    inst_id=snap.identity.inst_id,
                    ord_id=snap.identity.ord_id,
                    cl_ord_id=snap.identity.cl_ord_id,
                    previous_state=snap.state,
                    current_state=snap.state,
                    state_changed=False,
                    is_duplicate_event=True,
                    is_stale_event=False,
                    ignored_on_terminal=snap.state
                    in {
                        OrderLifecycleState.FILLED,
                        OrderLifecycleState.CANCELED,
                        OrderLifecycleState.REJECTED,
                        OrderLifecycleState.EXPIRED,
                        OrderLifecycleState.INCONSISTENT,
                    },
                    normalized_fills=(),
                    reconciliation_result=None,
                    snapshot=snap,
                    persisted_reconciliation_version=snap.reconciliation_version,
                    accounting_invariant_satisfied=snap.accounting_invariant_satisfied,
                ),
                submitted=False,
            )

        # Contrôle de slippage exécuté au plus près du POST d'exécution MARKET
        # (avant create_local_order et avant gateway.place_order).
        await self._enforce_entry_slippage_guard(
            intent=intent,
            instrument=instrument,
            sizing=sizing,
        )

        created = await self._lifecycle.create_local_order(
            inst_id=intent.inst_id,
            side=intent.side,
            requested_contracts=intent.contracts,
            cl_ord_id=intent.cl_ord_id,
            ord_id="",
            ord_type=intent.ord_type,
            td_mode=intent.td_mode,
            pos_side=intent.pos_side,
            requested_price=intent.price,
            internal_uid=intent.internal_uid,
            slot_id=intent.slot_id,
            client_trade_uid=intent.client_trade_uid,
            algo_id=intent.algo_id,
            attach_algo_cl_ord_id=intent.attach_algo_cl_ord_id,
            order_role=intent.order_role,
        )
        try:
            ack = await self._gateway.place_order(
                td_mode=intent.td_mode,
                pos_side=intent.pos_side,
                sizing=sizing,
                inst_id=intent.inst_id,
                side=intent.side,
                ord_type=intent.ord_type,
                sz=intent.contracts,
                px=intent.price,
                cl_ord_id=intent.cl_ord_id,
                attach_algo_ords=(None if attach_sl_tp else ()),
            )
        except (OkxTimeoutError, OkxNetworkError, TimeoutError, ConnectionError) as exc:
            unknown = await self._lifecycle.mark_order_unknown(
                inst_id=intent.inst_id,
                internal_uid=created.internal_uid,
                cl_ord_id=intent.cl_ord_id,
                reason=f"POST ambigu : {exc}",
            )
            return OkxAdapterSubmission(
                intent=intent,
                lifecycle=unknown,
                submitted=True,
                s_code="UNKNOWN",
                s_msg=str(exc),
            )
        except Exception as exc:
            rejected = await self._lifecycle.mark_order_rejected(
                inst_id=intent.inst_id,
                internal_uid=created.internal_uid,
                cl_ord_id=intent.cl_ord_id,
                reason=f"Rejet OKX : {exc}",
            )
            s_code = str(getattr(exc, "s_code", None) or getattr(exc, "code", None) or "REJECTED")
            return OkxAdapterSubmission(
                intent=intent,
                lifecycle=rejected,
                submitted=True,
                s_code=s_code,
                s_msg=str(exc),
            )

        if attach_sl_tp and intent.attach_algo_cl_ord_id:
            self._tracked_algo_cl_ids[intent.inst_id] = intent.attach_algo_cl_ord_id

        accepted = await self._lifecycle.mark_order_accepted(
            inst_id=intent.inst_id,
            internal_uid=created.internal_uid,
            ord_id=ack.ord_id,
            cl_ord_id=intent.cl_ord_id,
            event_ts_ms=ack.ts_ms,
        )
        return OkxAdapterSubmission(
            intent=intent,
            lifecycle=accepted,
            submitted=True,
            s_code=ack.s_code,
            s_msg=ack.s_msg,
        )

    async def _reconcile_by_identifiers(
        self,
        *,
        instrument: OkxSwapInstrument,
        cl_ord_id: str,
        ord_id: str | None = None,
        fallback_uid: str = "",
    ) -> OkxAdapterReconciliation:
        self._lifecycle.register_instrument(instrument)
        persisted = await self._lifecycle.repository.get_order_checkpoint_by_client_id(
            inst_id=instrument.inst_id,
            cl_ord_id=cl_ord_id,
            trading_mode="demo",
            exchange="OKX",
        )
        if persisted is None:
            return OkxAdapterReconciliation(fallback_uid, False, None, "not_persisted")

        persisted_machine = OkxOrderStateMachine.from_checkpoint(persisted, instrument=instrument)
        persisted_uid = persisted_machine.identity.internal_uid

        order = await self._gateway.get_order(
            inst_id=instrument.inst_id,
            ord_id=ord_id or (persisted_machine.identity.ord_id or None),
            cl_ord_id=cl_ord_id,
        )
        source = "order"
        if order is None:
            candidates = await self._gateway.get_pending_orders(inst_id=instrument.inst_id)
            order = next((item for item in candidates if item.cl_ord_id == cl_ord_id), None)
            source = "pending"
        if order is None:
            for getter, label in (
                (self._gateway.get_orders_history, "history"),
                (self._gateway.get_orders_history_archive, "archive"),
            ):
                candidates = await getter(inst_id=instrument.inst_id)
                order = next((item for item in candidates if item.cl_ord_id == cl_ord_id), None)
                if order is not None:
                    source = label
                    break
        if order is None:
            return OkxAdapterReconciliation(persisted_uid, False, None, "not_found")

        fills = await self._gateway.get_fills(inst_id=instrument.inst_id, ord_id=order.ord_id)
        if not fills:
            fills = await self._gateway.get_fills_history(
                inst_id=instrument.inst_id, ord_id=order.ord_id
            )

        if hasattr(self._lifecycle, "ingest_order_event"):
            result = await self._lifecycle.ingest_order_event(
                order,
                fills=fills,
                internal_uid=persisted_uid,
                expect_complete_fills=True,
                auto_register_unknown=False,
            )
        else:
            result = await self._lifecycle.apply_order_snapshot(  # type: ignore[attr-defined]
                inst_id=instrument.inst_id,
                order=order,
                internal_uid=persisted_uid,
                fills=fills,
                expect_complete_fills=True,
                auto_register_unknown=False,
            )
        return OkxAdapterReconciliation(persisted_uid, True, result, source)

    async def reconcile(
        self,
        *,
        intent: OkxOrderIntent,
        instrument: OkxSwapInstrument,
    ) -> OkxAdapterReconciliation:
        """Résout UNKNOWN / PENDING par GET order/pending/history/fills, sans aucun POST."""
        return await self._reconcile_by_identifiers(
            instrument=instrument,
            cl_ord_id=intent.cl_ord_id,
            fallback_uid=intent.internal_uid,
        )

    async def has_active_order_for_slot(self, *, slot_id: str, inst_id: str) -> bool:
        """Détecte après redémarrage une intention active sans créer de nouvel ordre."""
        clean_target = inst_id.strip().upper()
        if not clean_target.endswith("-SWAP"):
            inst = await self._resolve_registered_instrument(clean_target)
            clean_target = inst.inst_id
        checkpoints = await self._lifecycle.repository.get_active_order_checkpoints_by_slot(
            slot_id=slot_id,
            inst_id=clean_target,
            trading_mode="demo",
            exchange="OKX",
        )
        return bool(checkpoints)

    # --------------------------------------------------------------------------
    # 3. Placement, Modification & Annulation d'ordres (ExchangeExecutionInterface)
    # --------------------------------------------------------------------------

    async def place_order(
        self,
        *,
        slot_id: str,
        symbol: str,
        trade_plan: TradePlan,
        risk_manager_quantity: Decimal | str | int,
        applied_leverage: int | Decimal,
        client_trade_uid: str,
        order_type: str = "market",
        td_mode: str | None = None,
        attach_sl_tp: bool = True,
    ) -> ExchangeOrderSubmissionResult:
        inst = await self._resolve_registered_instrument(symbol)
        resolved_td = (td_mode or self._default_td_mode).strip().lower()
        qty_dec = _to_strict_decimal(risk_manager_quantity, "risk_manager_quantity")
        lev_dec = _to_strict_decimal(applied_leverage, "applied_leverage")
        entry_ref = Decimal(str(trade_plan.entry_price))
        risk_unit = Decimal(str(trade_plan.risk_per_unit))
        planned_risk = qty_dec * risk_unit

        ord_sizing_type = (
            OkxOrderSizingType.MARKET
            if order_type.strip().lower() == "market"
            else OkxOrderSizingType.LIMIT
        )
        sizing = self._sizing.adapt_risk_manager_output(
            risk_manager_quantity=qty_dec,
            applied_leverage=int(lev_dec),
            trade_plan=trade_plan,
            instrument=inst,
            planned_monetary_risk=planned_risk,
            order_type=ord_sizing_type,
            reference_price=entry_ref,
            client_trade_uid=client_trade_uid,
        )

        preflight = await self._preflight.validate(
            gateway=self._gateway,
            instrument=inst,
            td_mode=resolved_td,
            sizing=sizing,
            side=sizing.side,
            requested_leverage=sizing.effective_leverage,
            required_margin=sizing.required_margin_quote,
        )
        intent = self.build_intent(
            instrument=inst,
            sizing=sizing,
            slot_id=slot_id,
            client_trade_uid=client_trade_uid,
            pos_side=preflight.order_pos_side,
            td_mode=resolved_td,
        )
        submission = await self.submit(
            intent=intent,
            instrument=inst,
            sizing=sizing,
            preflight_result=preflight,
            attach_sl_tp=attach_sl_tp,
        )

        # Pour un ordre MARKET accepté, effectuer immédiatement une lecture de réconciliation
        # afin de récupérer les fills si l'exécution a été instantanée.
        lifecycle_res = submission.lifecycle
        if (
            submission.intent.ord_type == "market"
            and lifecycle_res.current_state == OrderLifecycleState.PENDING
        ):
            try:
                rec = await self.reconcile(intent=submission.intent, instrument=inst)
                if rec.found and rec.lifecycle is not None:
                    lifecycle_res = rec.lifecycle
            except Exception as exc:
                logger.debug("[OKX Adapter] Réconciliation immédiate post-MARKET différée : %s", exc)

        snap = lifecycle_res.snapshot
        state_val = lifecycle_res.current_state.value
        succeeded = state_val not in {"REJECTED", "CANCELED", "EXPIRED", "INCONSISTENT"}

        return ExchangeOrderSubmissionResult(
            succeeded=succeeded,
            submitted=submission.submitted,
            exchange="OKX",
            trading_mode="demo",
            slot_id=slot_id,
            client_trade_uid=client_trade_uid,
            internal_uid=lifecycle_res.internal_uid,
            inst_id=inst.inst_id,
            ord_id=snap.identity.ord_id,
            cl_ord_id=submission.intent.cl_ord_id,
            attach_algo_cl_ord_id=submission.intent.attach_algo_cl_ord_id,
            side=submission.intent.side,
            pos_side=submission.intent.pos_side,
            td_mode=submission.intent.td_mode,
            ord_type=submission.intent.ord_type,
            requested_contracts=sizing.contracts,
            requested_base_quantity=sizing.effective_base_quantity,
            executed_contracts=snap.executed_contracts,
            executed_base_quantity=snap.executed_base_quantity,
            average_fill_price=snap.average_fill_price,
            normalized_entry_price=sizing.normalized_entry_price,
            normalized_stop_loss=sizing.normalized_stop_loss,
            normalized_take_profit=sizing.normalized_take_profit,
            applied_leverage=sizing.effective_leverage,
            lifecycle_state=state_val,
            s_code=submission.s_code,
            s_msg=submission.s_msg,
            error_message=(None if succeeded else (submission.s_msg or f"État={state_val}")),
        )

    async def amend_order(
        self,
        *,
        symbol: str,
        ord_id: str | None = None,
        cl_ord_id: str | None = None,
        new_base_quantity: Decimal | str | int | None = None,
        new_contracts: Decimal | str | int | None = None,
        new_price: Decimal | str | int | None = None,
    ) -> ExchangeOrderMutationOutcome:
        inst = await self._resolve_registered_instrument(symbol)
        if new_base_quantity is not None and new_contracts is not None:
            raise OkxDemoAdapterError(
                "amend_order() n'accepte pas simultanément 'new_base_quantity' et 'new_contracts'."
            )

        norm_px: Decimal | None = None
        if new_price is not None:
            px_dec = _to_strict_decimal(new_price, "new_price")
            norm_px = normalize_price_to_tick(inst, px_dec, mode=PriceRoundingMode.NEAREST)

        resolved_contracts: Decimal | None = None
        if new_contracts is not None:
            c_dec = _to_strict_decimal(new_contracts, "new_contracts")
            resolved_contracts = validate_contract_quantity(inst, c_dec, require_live=True)
        elif new_base_quantity is not None:
            b_dec = _to_strict_decimal(new_base_quantity, "new_base_quantity")
            resolved_contracts = base_quantity_to_contracts(
                inst,
                b_dec,
                reference_price=norm_px,
                rounding=LotRoundingMode.DOWN,
                require_live=True,
            )

        try:
            mut = await self._gateway.amend_order(
                inst_id=inst.inst_id,
                ord_id=ord_id,
                cl_ord_id=cl_ord_id,
                new_sz=resolved_contracts,
                new_px=norm_px,
            )
        except Exception as exc:
            s_code = str(getattr(exc, "s_code", None) or getattr(exc, "code", None) or "ERROR")
            return ExchangeOrderMutationOutcome(
                succeeded=False,
                inst_id=inst.inst_id,
                ord_id=ord_id or "",
                cl_ord_id=cl_ord_id or "",
                s_code=s_code,
                s_msg=str(exc),
                error_message=str(exc),
            )

        state_str: str | None = None
        if mut.cl_ord_id:
            try:
                rec = await self._reconcile_by_identifiers(
                    instrument=inst,
                    cl_ord_id=mut.cl_ord_id,
                    ord_id=mut.ord_id,
                )
                if rec.found and rec.lifecycle is not None:
                    state_str = rec.lifecycle.current_state.value
            except Exception:
                pass

        return ExchangeOrderMutationOutcome(
            succeeded=(mut.s_code == "0"),
            inst_id=inst.inst_id,
            ord_id=mut.ord_id,
            cl_ord_id=mut.cl_ord_id,
            lifecycle_state=state_str,
            s_code=mut.s_code,
            s_msg=mut.s_msg,
            error_message=(None if mut.s_code == "0" else mut.s_msg),
        )

    async def cancel_order(
        self,
        *,
        symbol: str,
        ord_id: str | None = None,
        cl_ord_id: str | None = None,
    ) -> ExchangeOrderMutationOutcome:
        inst = await self._resolve_registered_instrument(symbol)
        clean_ord_id = (ord_id or "").strip()
        clean_cl_id = (cl_ord_id or "").strip()

        tracked = self._lifecycle.get_memory_snapshot(
            inst_id=inst.inst_id,
            ord_id=clean_ord_id,
            cl_ord_id=clean_cl_id,
        )
        if tracked is not None and tracked.state in {
            OrderLifecycleState.PENDING,
            OrderLifecycleState.PARTIALLY_FILLED,
        }:
            try:
                await self._lifecycle.request_order_cancel(
                    inst_id=inst.inst_id,
                    internal_uid=tracked.identity.internal_uid,
                    ord_id=clean_ord_id,
                    cl_ord_id=clean_cl_id,
                    reason="Annulation demandée par Stark",
                )
            except Exception:
                pass

        try:
            mut = await self._gateway.cancel_order(
                inst_id=inst.inst_id,
                ord_id=clean_ord_id or None,
                cl_ord_id=clean_cl_id or None,
            )
        except Exception as exc:
            s_code = str(getattr(exc, "s_code", None) or getattr(exc, "code", None) or "ERROR")
            return ExchangeOrderMutationOutcome(
                succeeded=False,
                inst_id=inst.inst_id,
                ord_id=clean_ord_id,
                cl_ord_id=clean_cl_id,
                s_code=s_code,
                s_msg=str(exc),
                error_message=str(exc),
            )

        state_str: str | None = None
        target_cl = mut.cl_ord_id or clean_cl_id
        if target_cl:
            try:
                rec = await self._reconcile_by_identifiers(
                    instrument=inst,
                    cl_ord_id=target_cl,
                    ord_id=mut.ord_id,
                )
                if rec.found and rec.lifecycle is not None:
                    state_str = rec.lifecycle.current_state.value
            except Exception:
                pass

        return ExchangeOrderMutationOutcome(
            succeeded=(mut.s_code == "0"),
            inst_id=inst.inst_id,
            ord_id=mut.ord_id,
            cl_ord_id=mut.cl_ord_id,
            lifecycle_state=state_str,
            s_code=mut.s_code,
            s_msg=mut.s_msg,
            error_message=(None if mut.s_code == "0" else mut.s_msg),
        )

    # --------------------------------------------------------------------------
    # 4. Ordres conditionnels & Modification dynamique SL / TP
    # --------------------------------------------------------------------------

    async def get_pending_conditional_orders(
        self,
        *,
        symbol: str | None = None,
    ) -> tuple[ExchangeConditionalOrderSnapshot, ...]:
        inst: OkxSwapInstrument | None = None
        inst_id_filter: str | None = None
        if symbol is not None and symbol.strip():
            inst = await self._resolve_registered_instrument(symbol)
            inst_id_filter = inst.inst_id

        snapshots: list[ExchangeConditionalOrderSnapshot] = []
        seen_algo_ids: set[str] = set()
        for algo_type in ("oco", "conditional"):
            algos = await self._gateway.get_pending_algo_orders(
                ord_type=algo_type,
                inst_type="SWAP",
                inst_id=inst_id_filter,
            )
            for item in algos:
                if item.algo_id in seen_algo_ids:
                    continue
                seen_algo_ids.add(item.algo_id)
                item_inst = inst or await self._resolve_registered_instrument(item.inst_id)
                base_qty: Decimal | None = None
                if item.sz is not None and item_inst.is_base_valued_contract:
                    base_qty = contracts_to_base_quantity(item_inst, item.sz)
                snapshots.append(
                    ExchangeConditionalOrderSnapshot(
                        inst_id=item.inst_id,
                        algo_id=item.algo_id,
                        algo_cl_ord_id=item.algo_cl_ord_id,
                        ord_type=item.ord_type,
                        side=item.side,
                        pos_side=item.pos_side,
                        td_mode=item.td_mode,
                        state=item.state,
                        contracts=item.sz,
                        base_quantity=base_qty,
                        tp_trigger_px=item.tp_trigger_px,
                        sl_trigger_px=item.sl_trigger_px,
                        reduce_only=item.reduce_only,
                        created_at_ms=item.c_time_ms,
                        updated_at_ms=item.u_time_ms,
                    )
                )
        return tuple(snapshots)

    async def cancel_conditional_orders(
        self,
        *,
        symbol: str,
        algo_ids: tuple[str, ...] | list[str] | None = None,
        pos_side: str | None = None,
    ) -> tuple[ExchangeConditionalMutationOutcome, ...]:
        inst = await self._resolve_registered_instrument(symbol)
        target_ids: list[str] = []
        if algo_ids is not None:
            target_ids = [str(a).strip() for a in algo_ids if str(a).strip()]
        else:
            pending = await self.get_pending_conditional_orders(symbol=inst.inst_id)
            clean_ps = pos_side.strip().lower() if pos_side else None
            for alg in pending:
                if clean_ps is not None and alg.pos_side and alg.pos_side != clean_ps:
                    continue
                target_ids.append(alg.algo_id)

        if not target_ids:
            return ()

        batch = [{"instId": inst.inst_id, "algoId": aid} for aid in target_ids]
        results = await self._gateway.cancel_algo_orders(orders=batch)
        self._tracked_algo_cl_ids.pop(inst.inst_id, None)
        return tuple(
            ExchangeConditionalMutationOutcome(
                succeeded=(r.s_code == "0"),
                inst_id=inst.inst_id,
                algo_id=r.algo_id,
                algo_cl_ord_id=r.algo_cl_ord_id,
                s_code=r.s_code,
                s_msg=r.s_msg,
                error_message=(None if r.s_code == "0" else r.s_msg),
            )
            for r in results
        )

    async def modify_stop_loss(
        self,
        *,
        symbol: str,
        stop_loss: Decimal | str | int,
        side: TradeSide | str | None = None,
        algo_id: str | None = None,
        algo_cl_ord_id: str | None = None,
    ) -> ExchangeConditionalMutationOutcome:
        return await self.modify_sl_tp(
            symbol=symbol,
            stop_loss=stop_loss,
            take_profit=None,
            side=side,
            algo_id=algo_id,
            algo_cl_ord_id=algo_cl_ord_id,
        )

    async def modify_take_profit(
        self,
        *,
        symbol: str,
        take_profit: Decimal | str | int,
        side: TradeSide | str | None = None,
        algo_id: str | None = None,
        algo_cl_ord_id: str | None = None,
    ) -> ExchangeConditionalMutationOutcome:
        return await self.modify_sl_tp(
            symbol=symbol,
            stop_loss=None,
            take_profit=take_profit,
            side=side,
            algo_id=algo_id,
            algo_cl_ord_id=algo_cl_ord_id,
        )

    async def modify_sl_tp(
        self,
        *,
        symbol: str,
        stop_loss: Decimal | str | int | None = None,
        take_profit: Decimal | str | int | None = None,
        side: TradeSide | str | None = None,
        algo_id: str | None = None,
        algo_cl_ord_id: str | None = None,
    ) -> ExchangeConditionalMutationOutcome:
        if stop_loss is None and take_profit is None:
            raise OkxDemoAdapterError(
                "modify_sl_tp() exige au moins l'un de 'stop_loss' ou 'take_profit'."
            )

        inst = await self._resolve_registered_instrument(symbol)
        resolved_side = _normalize_trade_side_opt(side)

        # Si le sens de la position n'est pas fourni, l'inférer depuis la position ouverte sur OKX
        open_pos = await self.get_position(symbol=inst.inst_id)
        if resolved_side is None and open_pos is not None:
            resolved_side = TradeSide.BUY if open_pos.net_side == "BUY" else TradeSide.SELL

        rule = (
            DEFAULT_CONSERVATIVE_PRICE_POLICY.rule_for_side(resolved_side)
            if resolved_side is not None
            else None
        )

        norm_sl: Decimal | None = None
        if stop_loss is not None:
            sl_dec = parse_positive_decimal(
                _to_strict_decimal(stop_loss, "stop_loss"),
                "stop_loss",
                error_cls=OkxDemoAdapterError,
            )
            sl_mode = rule.stop_loss_mode if rule is not None else PriceRoundingMode.NEAREST
            norm_sl = normalize_price_to_tick(inst, sl_dec, mode=sl_mode)

        norm_tp: Decimal | None = None
        if take_profit is not None:
            tp_dec = parse_positive_decimal(
                _to_strict_decimal(take_profit, "take_profit"),
                "take_profit",
                error_cls=OkxDemoAdapterError,
            )
            tp_mode = rule.take_profit_mode if rule is not None else PriceRoundingMode.NEAREST
            norm_tp = normalize_price_to_tick(inst, tp_dec, mode=tp_mode)

        clean_algo_id = (algo_id or "").strip() or None
        clean_algo_cl_id = (
            (algo_cl_ord_id or "").strip()
            or self._tracked_algo_cl_ids.get(inst.inst_id)
            or None
        )

        # Rechercher l'ordre conditionnel actif sur OKX si aucun identifiant explicite n'est fourni
        if clean_algo_id is None:
            pending_algos = await self.get_pending_conditional_orders(symbol=inst.inst_id)
            matched: ExchangeConditionalOrderSnapshot | None = None
            if clean_algo_cl_id is not None:
                matched = next(
                    (a for a in pending_algos if a.algo_cl_ord_id == clean_algo_cl_id),
                    None,
                )
            if matched is None and pending_algos:
                if resolved_side is not None:
                    expected_exit_side = "sell" if resolved_side == TradeSide.BUY else "buy"
                    matched = next(
                        (a for a in pending_algos if a.side == expected_exit_side),
                        pending_algos[0],
                    )
                else:
                    matched = pending_algos[0]
            if matched is not None:
                clean_algo_id = matched.algo_id
                clean_algo_cl_id = matched.algo_cl_ord_id or clean_algo_cl_id

        try:
            if clean_algo_id is not None or clean_algo_cl_id is not None:
                res = await self._gateway.amend_algo_orders(
                    inst_id=inst.inst_id,
                    algo_id=clean_algo_id,
                    algo_cl_ord_id=(None if clean_algo_id is not None else clean_algo_cl_id),
                    new_sl_trigger_px=norm_sl,
                    new_sl_ord_px=("-1" if norm_sl is not None else None),
                    new_tp_trigger_px=norm_tp,
                    new_tp_ord_px=("-1" if norm_tp is not None else None),
                )
                if res.algo_cl_ord_id:
                    self._tracked_algo_cl_ids[inst.inst_id] = res.algo_cl_ord_id
                return ExchangeConditionalMutationOutcome(
                    succeeded=(res.s_code == "0"),
                    inst_id=inst.inst_id,
                    algo_id=res.algo_id,
                    algo_cl_ord_id=res.algo_cl_ord_id,
                    normalized_stop_loss=norm_sl,
                    normalized_take_profit=norm_tp,
                    s_code=res.s_code,
                    s_msg=res.s_msg,
                    error_message=(None if res.s_code == "0" else res.s_msg),
                )

            # Aucun ordre Algo existant : si une position est ouverte sur OKX, créer une protection reduceOnly
            if open_pos is None or resolved_side is None:
                return ExchangeConditionalMutationOutcome(
                    succeeded=False,
                    inst_id=inst.inst_id,
                    algo_id="",
                    algo_cl_ord_id="",
                    normalized_stop_loss=norm_sl,
                    normalized_take_profit=norm_tp,
                    s_code="NO_ACTIVE_ALGO_OR_POSITION",
                    s_msg="Aucun ordre conditionnel actif ni position ouverte à protéger.",
                    error_message="Aucun ordre conditionnel actif ni position ouverte à protéger.",
                )

            exit_side = "sell" if resolved_side == TradeSide.BUY else "buy"
            ord_type = "oco" if (norm_sl is not None and norm_tp is not None) else "conditional"
            new_algo_cl = generate_okx_attach_algo_cl_ord_id()
            placed = await self._gateway.place_algo_order(
                inst_id=inst.inst_id,
                td_mode=open_pos.mgn_mode or self._default_td_mode,
                side=exit_side,
                ord_type=ord_type,
                pos_side=open_pos.pos_side or "net",
                sz=open_pos.contracts,
                algo_cl_ord_id=new_algo_cl,
                tp_trigger_px=norm_tp,
                sl_trigger_px=norm_sl,
                reduce_only=True,
            )
            self._tracked_algo_cl_ids[inst.inst_id] = new_algo_cl
            return ExchangeConditionalMutationOutcome(
                succeeded=(placed.s_code == "0"),
                inst_id=inst.inst_id,
                algo_id=placed.algo_id,
                algo_cl_ord_id=placed.algo_cl_ord_id or new_algo_cl,
                normalized_stop_loss=norm_sl,
                normalized_take_profit=norm_tp,
                s_code=placed.s_code,
                s_msg=placed.s_msg,
                error_message=(None if placed.s_code == "0" else placed.s_msg),
            )
        except Exception as exc:
            s_code = str(getattr(exc, "s_code", None) or getattr(exc, "code", None) or "ERROR")
            return ExchangeConditionalMutationOutcome(
                succeeded=False,
                inst_id=inst.inst_id,
                algo_id=clean_algo_id or "",
                algo_cl_ord_id=clean_algo_cl_id or "",
                normalized_stop_loss=norm_sl,
                normalized_take_profit=norm_tp,
                s_code=s_code,
                s_msg=str(exc),
                error_message=str(exc),
            )

    # --------------------------------------------------------------------------
    # 5. Clôture `reduceOnly` de position avec annulation des algos SL/TP
    # --------------------------------------------------------------------------

    async def close_position(
        self,
        *,
        slot_id: str,
        symbol: str,
        position_side: TradeSide | str,
        base_quantity: Decimal | str | int | None = None,
        contracts: Decimal | str | int | None = None,
        client_trade_uid: str | None = None,
        td_mode: str | None = None,
        cancel_pending_algos: bool = True,
    ) -> ExchangeClosePositionResult:
        inst = await self._resolve_registered_instrument(symbol)
        resolved_pos_side_enum = _normalize_trade_side_opt(position_side)
        if resolved_pos_side_enum is None:
            raise OkxDemoAdapterError("position_side est obligatoire pour close_position().")

        exit_order_side = "sell" if resolved_pos_side_enum == TradeSide.BUY else "buy"
        expected_net_side = "BUY" if resolved_pos_side_enum == TradeSide.BUY else "SELL"

        # 1. Inspecter la position réellement ouverte sur OKX
        open_positions = await self.get_open_positions(symbol=inst.inst_id)
        matched_pos = next(
            (p for p in open_positions if p.net_side == expected_net_side),
            None,
        )

        # 2. Annuler les algos conditionnels SL/TP en attente pour éviter tout déclenchement orphelin
        canceled_algo_ids: list[str] = []
        if cancel_pending_algos:
            try:
                target_ps = matched_pos.pos_side if matched_pos is not None else None
                canceled = await self.cancel_conditional_orders(
                    symbol=inst.inst_id,
                    pos_side=target_ps,
                )
                canceled_algo_ids = [c.algo_id for c in canceled if c.succeeded and c.algo_id]
            except Exception as exc:
                logger.warning(
                    "[OKX Adapter] Avertissement lors de l'annulation des algos SL/TP avant clôture sur %s : %s",
                    inst.inst_id,
                    exc,
                )

        if matched_pos is None or matched_pos.contracts <= Decimal("0"):
            return ExchangeClosePositionResult(
                succeeded=True,
                submitted=False,
                inst_id=inst.inst_id,
                ord_id="",
                cl_ord_id="",
                closed_contracts=Decimal("0"),
                closed_base_quantity=Decimal("0"),
                canceled_algo_ids=tuple(canceled_algo_ids),
                lifecycle_state="ALREADY_FLAT",
                s_code="0",
                s_msg="Position déjà clôturée sur OKX",
                already_flat=True,
            )

        # 3. Déterminer le nombre exact de contrats SWAP en Decimal (plafonné à la position réelle)
        ref_px = matched_pos.mark_price or matched_pos.entry_price
        if contracts is not None:
            req_contracts = validate_contract_quantity(
                inst,
                _to_strict_decimal(contracts, "contracts"),
                require_live=True,
            )
            close_contracts = min(req_contracts, matched_pos.contracts)
        elif base_quantity is not None:
            req_base = _to_strict_decimal(base_quantity, "base_quantity")
            converted = base_quantity_to_contracts(
                inst,
                req_base,
                reference_price=ref_px,
                rounding=LotRoundingMode.DOWN,
                require_live=True,
            )
            close_contracts = min(converted, matched_pos.contracts)
            # Éviter de laisser un résidu inférieur à minSz lors d'une clôture complète
            if (matched_pos.contracts - close_contracts) < inst.min_sz:
                close_contracts = matched_pos.contracts
        else:
            close_contracts = matched_pos.contracts

        close_base_qty = contracts_to_base_quantity(
            inst,
            close_contracts,
            reference_price=ref_px,
        )
        resolved_td = (matched_pos.mgn_mode or td_mode or self._default_td_mode).strip().lower()
        resolved_okx_pos_side = (matched_pos.pos_side or "net").strip().lower()
        close_cl_ord_id = generate_okx_cl_ord_id()
        trade_uid = (client_trade_uid or f"close-{slot_id}-{uuid4().hex[:12]}").strip()

        # 4. Persistance SQLite pré-envoi (`CREATED`, `order_role='exit'`) avant le POST reduceOnly
        created = await self._lifecycle.create_local_order(
            inst_id=inst.inst_id,
            side=exit_order_side,
            requested_contracts=close_contracts,
            cl_ord_id=close_cl_ord_id,
            ord_id="",
            ord_type="market",
            td_mode=resolved_td,
            pos_side=resolved_okx_pos_side,
            requested_price=None,
            internal_uid=f"okx-demo-exit-{uuid4().hex}",
            slot_id=slot_id,
            client_trade_uid=trade_uid,
            order_role="exit",
        )

        try:
            ack = await self._gateway.place_order(
                td_mode=resolved_td,
                pos_side=resolved_okx_pos_side,
                inst_id=inst.inst_id,
                side=exit_order_side,
                ord_type="market",
                sz=close_contracts,
                cl_ord_id=close_cl_ord_id,
                reduce_only=True,
            )
        except (OkxTimeoutError, OkxNetworkError, TimeoutError, ConnectionError) as exc:
            unknown = await self._lifecycle.mark_order_unknown(
                inst_id=inst.inst_id,
                internal_uid=created.internal_uid,
                cl_ord_id=close_cl_ord_id,
                reason=f"POST clôture reduceOnly ambigu : {exc}",
            )
            return ExchangeClosePositionResult(
                succeeded=False,
                submitted=True,
                inst_id=inst.inst_id,
                ord_id="",
                cl_ord_id=close_cl_ord_id,
                closed_contracts=Decimal("0"),
                closed_base_quantity=Decimal("0"),
                canceled_algo_ids=tuple(canceled_algo_ids),
                lifecycle_state=unknown.current_state.value,
                s_code="UNKNOWN",
                s_msg=str(exc),
                error_message=str(exc),
            )
        except Exception as exc:
            rejected = await self._lifecycle.mark_order_rejected(
                inst_id=inst.inst_id,
                internal_uid=created.internal_uid,
                cl_ord_id=close_cl_ord_id,
                reason=f"Rejet clôture OKX : {exc}",
            )
            s_code = str(getattr(exc, "s_code", None) or getattr(exc, "code", None) or "REJECTED")
            return ExchangeClosePositionResult(
                succeeded=False,
                submitted=True,
                inst_id=inst.inst_id,
                ord_id="",
                cl_ord_id=close_cl_ord_id,
                closed_contracts=Decimal("0"),
                closed_base_quantity=Decimal("0"),
                canceled_algo_ids=tuple(canceled_algo_ids),
                lifecycle_state=rejected.current_state.value,
                s_code=s_code,
                s_msg=str(exc),
                error_message=str(exc),
            )

        accepted = await self._lifecycle.mark_order_accepted(
            inst_id=inst.inst_id,
            internal_uid=created.internal_uid,
            ord_id=ack.ord_id,
            cl_ord_id=close_cl_ord_id,
            event_ts_ms=ack.ts_ms,
        )

        # Réconciliation immédiate des fills de clôture
        exec_summary = await self.get_execution_summary(
            symbol=inst.inst_id,
            order_id=ack.ord_id,
            cl_ord_id=close_cl_ord_id,
        )
        final_state = accepted.current_state.value
        try:
            rec = await self._reconcile_by_identifiers(
                instrument=inst,
                cl_ord_id=close_cl_ord_id,
                ord_id=ack.ord_id,
                fallback_uid=created.internal_uid,
            )
            if rec.found and rec.lifecycle is not None:
                final_state = rec.lifecycle.current_state.value
        except Exception:
            pass

        return ExchangeClosePositionResult(
            succeeded=(ack.s_code == "0"),
            submitted=True,
            inst_id=inst.inst_id,
            ord_id=ack.ord_id,
            cl_ord_id=close_cl_ord_id,
            closed_contracts=exec_summary.executed_contracts or close_contracts,
            closed_base_quantity=exec_summary.executed_base_qty or close_base_qty,
            average_exit_price=exec_summary.avg_price,
            fees=exec_summary.fees,
            realized_pnl=exec_summary.closed_pnl,
            canceled_algo_ids=tuple(canceled_algo_ids),
            lifecycle_state=final_state,
            s_code=ack.s_code,
            s_msg=ack.s_msg,
        )

    # --------------------------------------------------------------------------
    # 6. Lecture des positions & du compte
    # --------------------------------------------------------------------------

    async def get_open_positions(
        self,
        *,
        symbol: str | None = None,
    ) -> tuple[ExchangePositionSnapshot, ...]:
        inst_filter: str | None = None
        preloaded_inst: OkxSwapInstrument | None = None
        if symbol is not None and symbol.strip():
            preloaded_inst = await self._resolve_registered_instrument(symbol)
            inst_filter = preloaded_inst.inst_id

        raw_positions = await self._gateway.get_positions(
            inst_type="SWAP",
            inst_id=inst_filter,
        )
        out: list[ExchangePositionSnapshot] = []
        for p in raw_positions:
            if p.pos == Decimal("0"):
                continue
            inst = preloaded_inst or await self._resolve_registered_instrument(p.inst_id)
            abs_contracts = abs(p.pos)
            ref_px = p.mark_px or p.avg_px
            base_qty = contracts_to_base_quantity(
                inst,
                abs_contracts,
                reference_price=ref_px,
            )
            if p.pos_side == "long":
                net_side = "BUY"
            elif p.pos_side == "short":
                net_side = "SELL"
            else:
                net_side = "BUY" if p.pos > Decimal("0") else "SELL"

            out.append(
                ExchangePositionSnapshot(
                    exchange="OKX",
                    environment=TradingEnvironment.DEMO,
                    inst_id=p.inst_id,
                    symbol=inst.canonical_stark_symbol or p.inst_id,
                    pos_side=p.pos_side or "net",
                    net_side=net_side,
                    mgn_mode=p.mgn_mode,
                    contracts=abs_contracts,
                    base_quantity=base_qty,
                    entry_price=p.avg_px,
                    mark_price=p.mark_px,
                    liquidation_price=p.liq_px,
                    leverage=p.lever,
                    margin=p.margin if p.margin is not None else p.imr,
                    unrealized_pnl=p.upl,
                    updated_at_ms=p.u_time_ms,
                )
            )
        return tuple(out)

    async def get_position(
        self,
        *,
        symbol: str,
        pos_side: str | None = None,
    ) -> ExchangePositionSnapshot | None:
        positions = await self.get_open_positions(symbol=symbol)
        if not positions:
            return None
        if pos_side is not None and pos_side.strip():
            clean_ps = pos_side.strip().lower()
            for item in positions:
                if item.pos_side == clean_ps or item.net_side.lower() == clean_ps:
                    return item
            return None
        return positions[0]

    async def get_account_snapshot(
        self,
        *,
        currency: str = "USDT",
    ) -> ExchangeAccountSnapshot:
        bal = await self._gateway.get_account_balance(asset=currency)
        return ExchangeAccountSnapshot(
            exchange="OKX",
            environment=TradingEnvironment.DEMO,
            currency=str(bal["currency"]),
            total_equity=bal.get("total_equity"),
            currency_equity=bal.get("currency_equity"),
            available_balance=bal.get("available_balance"),
            cash_balance=bal.get("cash_balance"),
            unrealized_pnl=bal.get("unrealized_pnl"),
            frozen_margin=bal.get("frozen_margin"),
        )

    async def get_account_config(self) -> dict[str, Any]:
        cfg = await self._gateway.get_account_config()
        return {
            "acct_lv": cfg.get("acct_lv"),
            "pos_mode": cfg.get("pos_mode"),
            "auto_loan": cfg.get("auto_loan"),
            "level": cfg.get("level"),
            "perm": cfg.get("perm"),
        }

    # --------------------------------------------------------------------------
    # 7. Réconciliation & Résumé d'exécution
    # --------------------------------------------------------------------------

    async def reconcile_order(
        self,
        *,
        symbol: str,
        cl_ord_id: str,
        ord_id: str | None = None,
    ) -> ExchangeReconciliationOutcome:
        inst = await self._resolve_registered_instrument(symbol)
        rec = await self._reconcile_by_identifiers(
            instrument=inst,
            cl_ord_id=cl_ord_id,
            ord_id=ord_id,
        )
        if not rec.found or rec.lifecycle is None:
            return ExchangeReconciliationOutcome(
                internal_uid=rec.internal_uid,
                inst_id=inst.inst_id,
                ord_id=ord_id or "",
                cl_ord_id=cl_ord_id,
                found=False,
                source=rec.source,
                lifecycle_state="UNKNOWN",
                executed_contracts=Decimal("0"),
                executed_base_quantity=Decimal("0"),
                average_fill_price=None,
            )

        snap = rec.lifecycle.snapshot
        settle_fee = (
            snap.fees_by_ccy.get(snap.settle_ccy)
            if snap.settle_ccy in snap.fees_by_ccy
            else (Decimal("0") if not snap.fees_by_ccy and snap.fill_count > 0 else None)
        )
        return ExchangeReconciliationOutcome(
            internal_uid=rec.internal_uid,
            inst_id=inst.inst_id,
            ord_id=snap.identity.ord_id,
            cl_ord_id=snap.identity.cl_ord_id,
            found=True,
            source=rec.source,
            lifecycle_state=rec.lifecycle.current_state.value,
            executed_contracts=snap.executed_contracts,
            executed_base_quantity=snap.executed_base_quantity,
            average_fill_price=snap.average_fill_price,
            total_fee_quote=settle_fee,
            realized_pnl_quote=snap.net_pnl if snap.net_pnl is not None else snap.gross_pnl,
        )

    async def reconcile_pending_orders(self) -> tuple[ExchangeReconciliationOutcome, ...]:
        checkpoints = await self._lifecycle.repository.get_all_active_order_checkpoints(
            trading_mode="demo",
            exchange="OKX",
        )
        outcomes: list[ExchangeReconciliationOutcome] = []
        for ckpt in checkpoints:
            identity = ckpt.get("identity") if isinstance(ckpt.get("identity"), dict) else {}
            inst_id = str(identity.get("inst_id", "")).strip()
            cl_ord_id = str(identity.get("cl_ord_id", "")).strip()
            ord_id = str(identity.get("ord_id", "")).strip() or None
            if not inst_id or not cl_ord_id:
                continue
            outcomes.append(
                await self.reconcile_order(
                    symbol=inst_id,
                    cl_ord_id=cl_ord_id,
                    ord_id=ord_id,
                )
            )
        return tuple(outcomes)

    async def get_execution_summary(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        cl_ord_id: str | None = None,
    ) -> ExchangeExecutionSummary:
        inst = await self._resolve_registered_instrument(symbol)
        clean_ord_id = (order_id or "").strip() or None
        clean_cl_id = (cl_ord_id or "").strip() or None
        if clean_ord_id is None and clean_cl_id is None:
            return ExchangeExecutionSummary(
                order_id=None,
                cl_ord_id=None,
                inst_id=inst.inst_id,
                confirmed=False,
            )

        order = await self._gateway.get_order(
            inst_id=inst.inst_id,
            ord_id=clean_ord_id,
            cl_ord_id=clean_cl_id,
        )
        if order is None:
            for getter in (self._gateway.get_orders_history, self._gateway.get_orders_history_archive):
                items = await getter(inst_id=inst.inst_id)
                order = next(
                    (
                        it
                        for it in items
                        if (clean_ord_id and it.ord_id == clean_ord_id)
                        or (clean_cl_id and it.cl_ord_id == clean_cl_id)
                    ),
                    None,
                )
                if order is not None:
                    break

        resolved_ord_id = order.ord_id if order is not None else clean_ord_id
        resolved_cl_id = order.cl_ord_id if order is not None else clean_cl_id

        fills = ()
        if resolved_ord_id:
            fills = await self._gateway.get_fills(inst_id=inst.inst_id, ord_id=resolved_ord_id)
            if not fills:
                fills = await self._gateway.get_fills_history(
                    inst_id=inst.inst_id, ord_id=resolved_ord_id
                )

        if fills:
            agg = aggregate_order_fills(
                fills,
                inst,
                ord_id=resolved_ord_id,
            )
            fee_abs = (
                agg.fee_paid_for(inst.settle_ccy)
                if not agg.has_multi_currency_fees
                else None
            )
            closed_pnl_val = agg.net_pnl if agg.net_pnl is not None else agg.gross_pnl
            return ExchangeExecutionSummary(
                order_id=resolved_ord_id,
                cl_ord_id=resolved_cl_id,
                inst_id=inst.inst_id,
                confirmed=(agg.executed_contracts > Decimal("0")),
                avg_price=agg.average_fill_price,
                executed_contracts=agg.executed_contracts,
                executed_base_qty=agg.executed_qty,
                fees=fee_abs,
                closed_pnl=closed_pnl_val if agg.fill_count > 0 else None,
                exec_time=ms_to_utc_datetime(agg.last_fill_ts_ms),
            )

        if order is not None and order.acc_fill_sz is not None and order.acc_fill_sz > Decimal("0"):
            base_qty = contracts_to_base_quantity(
                inst,
                order.acc_fill_sz,
                reference_price=order.avg_px,
            )
            fee_abs = abs(order.fee) if order.fee is not None else None
            return ExchangeExecutionSummary(
                order_id=order.ord_id,
                cl_ord_id=order.cl_ord_id,
                inst_id=inst.inst_id,
                confirmed=True,
                avg_price=order.avg_px,
                executed_contracts=order.acc_fill_sz,
                executed_base_qty=base_qty,
                fees=fee_abs,
                closed_pnl=order.pnl,
                exec_time=ms_to_utc_datetime(order.fill_time_ms or order.u_time_ms),
            )

        return ExchangeExecutionSummary(
            order_id=resolved_ord_id,
            cl_ord_id=resolved_cl_id,
            inst_id=inst.inst_id,
            confirmed=False,
        )
