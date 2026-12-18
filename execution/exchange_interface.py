"""
execution/exchange_interface.py

Interface d'exécution commune isolant le moteur métier de Stark (ExecutionEngine,
TradeManager, SlotOrchestrator, Startup, Services de lecture) des spécificités
techniques de l'API OKX V5.

Principes architecturaux :
- OKX est l'unique implémentation active (aucun adaptateur Bybit ni structure
  héritée `retCode` / `retMsg`).
- Toutes les grandeurs financières sont typées en `Decimal` (zéro `float` financier).
- Les réponses de mutation exposent explicitement les codes natifs (`s_code`, `s_msg`)
  et l'état de la machine à états (`lifecycle_state`).
- Cloisonnement strict des environnements (`PAPER` indépendant, `DEMO` sur OKX Demo,
  `LIVE` verrouillé).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from config.trading_mode import TradingEnvironment
from strategy.models import TradePlan, TradeSide


# ==============================================================================
# Modèles de transfert immuables de l'interface d'exécution commune
# ==============================================================================


@dataclass(frozen=True, slots=True)
class ExchangeHealthSnapshot:
    """État de connectivité REST et WebSocket privé de l'adaptateur d'exécution."""

    exchange: str
    environment: TradingEnvironment
    is_demo: bool
    reachable: bool
    server_time_ms: int | None = None
    server_iso_utc: str | None = None
    private_ws_connected: bool = False
    private_ws_authenticated: bool = False
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class ExchangePreflightReport:
    """Résultat normalisé d'une validation pré-vol du compte et de l'instrument."""

    exchange: str
    environment: TradingEnvironment
    inst_id: str
    acct_lv: str
    pos_mode: str
    td_mode: str
    margin_ccy: str
    available_margin: Decimal
    total_equity: Decimal | None
    required_margin: Decimal | None
    order_pos_side: str
    leverage_pos_side: str | None
    requested_leverage: Decimal | None
    current_exchange_leverage: Decimal | None
    instrument_max_leverage: Decimal | None
    leverage_sync_required: bool


@dataclass(frozen=True, slots=True)
class ExchangeLeverageSyncResult:
    """Résultat d'une vérification/synchronisation du levier sur l'instrument cible."""

    inst_id: str
    td_mode: str
    pos_side: str | None
    previous_leverage: Decimal | None
    applied_leverage: Decimal
    synced: bool
    changed: bool


@dataclass(frozen=True, slots=True)
class ExchangeOrderSubmissionResult:
    """Résultat complet et typé d'une soumission d'ordre d'entrée."""

    succeeded: bool
    submitted: bool
    exchange: str
    trading_mode: str
    slot_id: str
    client_trade_uid: str
    internal_uid: str
    inst_id: str
    ord_id: str
    cl_ord_id: str
    attach_algo_cl_ord_id: str
    side: str
    pos_side: str
    td_mode: str
    ord_type: str
    requested_contracts: Decimal
    requested_base_quantity: Decimal
    executed_contracts: Decimal
    executed_base_quantity: Decimal
    average_fill_price: Decimal | None
    normalized_entry_price: Decimal
    normalized_stop_loss: Decimal
    normalized_take_profit: Decimal
    applied_leverage: Decimal
    lifecycle_state: str
    s_code: str = "0"
    s_msg: str = ""
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class ExchangeOrderMutationOutcome:
    """Résultat d'une annulation ou modification d'un ordre régulier ouvert."""

    succeeded: bool
    inst_id: str
    ord_id: str
    cl_ord_id: str
    lifecycle_state: str | None = None
    s_code: str = "0"
    s_msg: str = ""
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class ExchangeConditionalOrderSnapshot:
    """Représentation normalisée d'un ordre conditionnel / OCO SL-TP actif."""

    inst_id: str
    algo_id: str
    algo_cl_ord_id: str
    ord_type: str
    side: str
    pos_side: str
    td_mode: str
    state: str
    contracts: Decimal | None
    base_quantity: Decimal | None
    tp_trigger_px: Decimal | None
    sl_trigger_px: Decimal | None
    reduce_only: bool
    created_at_ms: int | None = None
    updated_at_ms: int | None = None


@dataclass(frozen=True, slots=True)
class ExchangeConditionalMutationOutcome:
    """Résultat d'un placement, d'une modification (SL/TP) ou d'une annulation d'ordre Algo."""

    succeeded: bool
    inst_id: str
    algo_id: str
    algo_cl_ord_id: str
    normalized_stop_loss: Decimal | None = None
    normalized_take_profit: Decimal | None = None
    s_code: str = "0"
    s_msg: str = ""
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class ExchangeClosePositionResult:
    """Résultat typé d'une clôture `reduceOnly` de position avec nettoyage des algos SL/TP."""

    succeeded: bool
    submitted: bool
    inst_id: str
    ord_id: str
    cl_ord_id: str
    closed_contracts: Decimal
    closed_base_quantity: Decimal
    average_exit_price: Decimal | None = None
    fees: Decimal | None = None
    realized_pnl: Decimal | None = None
    canceled_algo_ids: tuple[str, ...] = ()
    lifecycle_state: str = ""
    s_code: str = "0"
    s_msg: str = ""
    already_flat: bool = False
    error_message: str | None = None


@dataclass(frozen=True, slots=True)
class ExchangePositionSnapshot:
    """Snapshot normalisé d'une position ouverte sur l'exchange."""

    exchange: str
    environment: TradingEnvironment
    inst_id: str
    symbol: str
    pos_side: str
    net_side: str
    mgn_mode: str
    contracts: Decimal
    base_quantity: Decimal
    entry_price: Decimal | None
    mark_price: Decimal | None
    liquidation_price: Decimal | None
    leverage: Decimal | None
    margin: Decimal | None
    unrealized_pnl: Decimal | None
    updated_at_ms: int | None = None


@dataclass(frozen=True, slots=True)
class ExchangeAccountSnapshot:
    """Snapshot normalisé en `Decimal` du solde et de la marge du compte."""

    exchange: str
    environment: TradingEnvironment
    currency: str
    total_equity: Decimal | None
    currency_equity: Decimal | None
    available_balance: Decimal | None
    cash_balance: Decimal | None
    unrealized_pnl: Decimal | None
    frozen_margin: Decimal | None


@dataclass(frozen=True, slots=True)
class ExchangeReconciliationOutcome:
    """Résultat de réconciliation d'un ordre (REST ou WebSocket privé + SQLite)."""

    internal_uid: str
    inst_id: str
    ord_id: str
    cl_ord_id: str
    found: bool
    source: str
    lifecycle_state: str
    executed_contracts: Decimal
    executed_base_quantity: Decimal
    average_fill_price: Decimal | None
    total_fee_quote: Decimal | None = None
    realized_pnl_quote: Decimal | None = None


@dataclass(frozen=True, slots=True)
class ExchangeExecutionSummary:
    """Résumé financier confirmé d'un ordre exécuté (ouverture ou clôture)."""

    order_id: str | None
    cl_ord_id: str | None
    inst_id: str
    confirmed: bool
    avg_price: Decimal | None = None
    executed_contracts: Decimal | None = None
    executed_base_qty: Decimal | None = None
    fees: Decimal | None = None
    closed_pnl: Decimal | None = None
    exec_time: datetime | None = None


# ==============================================================================
# Contrat abstrait commun entre le moteur de stratégie/exécution et l'exchange
# ==============================================================================


class ExchangeExecutionInterface(ABC):
    """
    Interface commune d'exécution pour Stark.
    Isole intégralement `ExecutionEngine`, `TradeManager` et `SlotOrchestrator`
    des détails protocolaires d'OKX V5.
    """

    @property
    @abstractmethod
    def exchange_name(self) -> str:
        """Identifiant canonique de l'exchange ('OKX')."""

    @property
    @abstractmethod
    def environment(self) -> TradingEnvironment:
        """Environnement d'exécution verrouillé de l'adaptateur."""

    @property
    @abstractmethod
    def is_demo(self) -> bool:
        """Indique si l'adaptateur opère exclusivement sur l'environnement Demo."""

    # --------------------------------------------------------------------------
    # 1. Initialisation, Santé & Fermeture
    # --------------------------------------------------------------------------

    @abstractmethod
    async def initialize(self) -> None:
        """Initialise le gateway REST, la restauration SQLite et les ressources associées."""

    @abstractmethod
    async def close(self) -> None:
        """Arrête proprement le WebSocket privé (si démarré), le lifecycle SQLite et le client HTTP."""

    @abstractmethod
    async def check_health(self) -> ExchangeHealthSnapshot:
        """Vérifie en lecture seule la joignabilité du serveur et l'état du WebSocket privé."""

    # --------------------------------------------------------------------------
    # 2. Validation pré-vol & Synchronisation du levier
    # --------------------------------------------------------------------------

    @abstractmethod
    async def validate_preflight(
        self,
        *,
        symbol: str,
        side: TradeSide | str | None = None,
        requested_leverage: Decimal | str | int | None = None,
        required_margin: Decimal | str | int | None = None,
        td_mode: str | None = None,
    ) -> ExchangePreflightReport:
        """Vérifie en lecture seule la compatibilité du compte, de la marge et de l'instrument."""

    @abstractmethod
    async def sync_leverage(
        self,
        *,
        symbol: str,
        leverage: Decimal | str | int,
        side: TradeSide | str | None = None,
        td_mode: str | None = None,
    ) -> ExchangeLeverageSyncResult:
        """Synchronise le levier sur l'exchange lorsque le levier courant diffère du levier requis."""

    # --------------------------------------------------------------------------
    # 3. Placement, Modification & Annulation d'ordres réguliers
    # --------------------------------------------------------------------------

    @abstractmethod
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
        """
        Dimensionne en contrats SWAP Decimal, valide le pré-vol, synchronise le levier,
        persiste l'intention en SQLite (`CREATED`), puis soumet l'ordre au maximum une fois.
        """

    @abstractmethod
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
        """Modifie le prix ou la quantité en contrats d'un ordre régulier ouvert."""

    @abstractmethod
    async def cancel_order(
        self,
        *,
        symbol: str,
        ord_id: str | None = None,
        cl_ord_id: str | None = None,
    ) -> ExchangeOrderMutationOutcome:
        """Annule un ordre régulier ouvert sur l'exchange et met à jour son cycle de vie."""

    # --------------------------------------------------------------------------
    # 4. Gestion des ordres conditionnels & Modification dynamique SL / TP
    # --------------------------------------------------------------------------

    @abstractmethod
    async def get_pending_conditional_orders(
        self,
        *,
        symbol: str | None = None,
    ) -> tuple[ExchangeConditionalOrderSnapshot, ...]:
        """Consulte en lecture seule les ordres conditionnels / OCO SL-TP en attente."""

    @abstractmethod
    async def cancel_conditional_orders(
        self,
        *,
        symbol: str,
        algo_ids: tuple[str, ...] | list[str] | None = None,
        pos_side: str | None = None,
    ) -> tuple[ExchangeConditionalMutationOutcome, ...]:
        """Annule un ou plusieurs ordres conditionnels SL/TP actifs sur l'instrument."""

    @abstractmethod
    async def modify_stop_loss(
        self,
        *,
        symbol: str,
        stop_loss: Decimal | str | int,
        side: TradeSide | str | None = None,
        algo_id: str | None = None,
        algo_cl_ord_id: str | None = None,
    ) -> ExchangeConditionalMutationOutcome:
        """Modifie le Stop Loss conditionnel d'une position ouverte avec normalisation `tickSz`."""

    @abstractmethod
    async def modify_take_profit(
        self,
        *,
        symbol: str,
        take_profit: Decimal | str | int,
        side: TradeSide | str | None = None,
        algo_id: str | None = None,
        algo_cl_ord_id: str | None = None,
    ) -> ExchangeConditionalMutationOutcome:
        """Modifie le Take Profit conditionnel d'une position ouverte avec normalisation `tickSz`."""

    @abstractmethod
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
        """Modifie conjointement ou séparément le SL et/ou le TP conditionnel d'une position."""

    # --------------------------------------------------------------------------
    # 5. Clôture de position
    # --------------------------------------------------------------------------

    @abstractmethod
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
        """
        Annule les ordres conditionnels SL/TP associés puis clôture la position
        par un ordre `reduceOnly=True` converti en contrats SWAP `Decimal`.
        """

    # --------------------------------------------------------------------------
    # 6. Lecture des positions & du compte
    # --------------------------------------------------------------------------

    @abstractmethod
    async def get_open_positions(
        self,
        *,
        symbol: str | None = None,
    ) -> tuple[ExchangePositionSnapshot, ...]:
        """Retourne les positions SWAP actuellement ouvertes (quantité en contrats et en actif de base)."""

    @abstractmethod
    async def get_position(
        self,
        *,
        symbol: str,
        pos_side: str | None = None,
    ) -> ExchangePositionSnapshot | None:
        """Retourne la position ouverte sur un symbole donné, ou `None` si aucune position n'est active."""

    @abstractmethod
    async def get_account_snapshot(
        self,
        *,
        currency: str = "USDT",
    ) -> ExchangeAccountSnapshot:
        """Retourne le solde et l'équité du compte en `Decimal`."""

    @abstractmethod
    async def get_account_config(self) -> dict[str, Any]:
        """Retourne la configuration non sensible du compte (`acct_lv`, `pos_mode`, `perm`, etc.)."""

    # --------------------------------------------------------------------------
    # 7. Réconciliation & Résumé d'exécution
    # --------------------------------------------------------------------------

    @abstractmethod
    async def reconcile_order(
        self,
        *,
        symbol: str,
        cl_ord_id: str,
        ord_id: str | None = None,
    ) -> ExchangeReconciliationOutcome:
        """Réconcilie un ordre précis en lecture seule (sans aucun POST) et persiste son état."""

    @abstractmethod
    async def reconcile_pending_orders(self) -> tuple[ExchangeReconciliationOutcome, ...]:
        """Réconcilie l'ensemble des ordres non terminaux ou `UNKNOWN` suivis dans SQLite."""

    @abstractmethod
    async def get_execution_summary(
        self,
        *,
        symbol: str,
        order_id: str | None = None,
        cl_ord_id: str | None = None,
    ) -> ExchangeExecutionSummary:
        """Récupère les détails financiers confirmés (prix moyen, frais, PnL réalisé) d'un ordre."""
