"""
core/startup.py

Restauration et resynchronisation des positions ouvertes et des ordres OKX Demo au démarrage.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
import logging
from typing import Any

from config.trading_mode import TradingEnvironment
from execution.exchange_interface import (
    ExchangeConditionalOrderSnapshot,
    ExchangeExecutionInterface,
    ExchangePositionSnapshot,
)
from execution.position_manager import PositionManager
from storage.trades import TradeRepository
from strategy.models import TradeSide, TradeStatus

logger = logging.getLogger(__name__)


def _match_okx_position(
    positions: tuple[ExchangePositionSnapshot, ...],
    symbol: str,
    side: TradeSide | str,
) -> ExchangePositionSnapshot | None:
    clean_sym = symbol.strip().upper()
    side_str = side.value.upper() if isinstance(side, TradeSide) else str(side).strip().upper()
    expected_net = "BUY" if side_str in ("BUY", "LONG") else "SELL"
    for pos in positions:
        sym_match = (
            pos.symbol.upper() == clean_sym
            or pos.inst_id.upper() == clean_sym
            or pos.inst_id.replace("-", "").upper().startswith(clean_sym)
        )
        if sym_match and pos.net_side == expected_net and pos.contracts > Decimal("0"):
            return pos
    return None


def _find_protective_algos_for_position(
    algos: tuple[ExchangeConditionalOrderSnapshot, ...],
    pos: ExchangePositionSnapshot,
) -> list[ExchangeConditionalOrderSnapshot]:
    expected_exit_side = "sell" if pos.net_side == "BUY" else "buy"
    matched: list[ExchangeConditionalOrderSnapshot] = []
    for alg in algos:
        if alg.inst_id.upper() != pos.inst_id.upper():
            continue
        if alg.side and alg.side.lower() != expected_exit_side:
            continue
        if pos.pos_side in ("long", "short") and alg.pos_side not in ("", pos.pos_side):
            continue
        matched.append(alg)
    return matched


async def resync_open_positions(
    *,
    trade_repository: TradeRepository,
    position_manager: PositionManager,
    exchange_adapter: ExchangeExecutionInterface | None = None,
    orchestrator: Any | None = None,
    demo_gateway: Any | None = None,
    live_gateway: Any | None = None,
) -> int:
    """
    Restaure au démarrage les positions DEMO ouvertes persistées dans `TradeRepository`
    en les réconciliant avec l'état réel du compte OKX Demo via `ExchangeExecutionInterface` :

    1. Ne touche jamais aux données `PAPER` (gérées indépendamment par `SqlitePaperRepository`)
       et refuse tout appel `LIVE`.
    2. Réconcilie les ordres SQLite non terminaux ou `UNKNOWN` (`reconcile_pending_orders()`).
    3. Charge les positions ouvertes OKX SWAP (`get_open_positions()`) et les ordres
       conditionnels SL/TP actifs (`get_pending_conditional_orders()`).
    4. Vérifie pour chaque trade DEMO restauré la cohérence de quantité et la présence
       des protections SL/TP sur OKX, et met à jour l'état du slot dans `SlotOrchestrator`
       sans réinitialiser ni écraser aucune base SQLite.
    """
    adapter: ExchangeExecutionInterface | None = exchange_adapter
    if adapter is None and isinstance(demo_gateway, ExchangeExecutionInterface):
        adapter = demo_gateway

    # 1. Réconcilier en lecture seule les ordres SQLite en attente / UNKNOWN (zéro POST)
    if adapter is not None:
        try:
            outcomes = await adapter.reconcile_pending_orders()
            if outcomes:
                logger.info(
                    "[STARTUP][OKX] %d ordre(s) SQLite en attente/UNKNOWN réconcilié(s) au démarrage.",
                    len(outcomes),
                )
        except Exception as exc:
            logger.warning(
                "[STARTUP][OKX] Avertissement lors de la réconciliation des ordres en attente : %s",
                exc,
            )

    try:
        open_trades = await trade_repository.open_trades()
    except Exception as exc:
        logger.warning(
            "[STARTUP] Lecture des positions ouvertes TradeRepository indisponible : %s",
            exc,
        )
        return 0

    # 2. Charger une seule fois le snapshot des positions et algos conditionnels OKX Demo
    okx_positions: tuple[ExchangePositionSnapshot, ...] = ()
    okx_algos: tuple[ExchangeConditionalOrderSnapshot, ...] = ()
    okx_fetch_ok = False
    if adapter is not None:
        try:
            okx_positions = await adapter.get_open_positions()
            okx_algos = await adapter.get_pending_conditional_orders()
            okx_fetch_ok = True
        except Exception as exc:
            logger.warning(
                "[STARTUP][OKX] Impossible de lire les positions/algos OKX Demo (conservation défensive) : %s",
                exc,
            )
            okx_fetch_ok = False

    restored_count = 0
    matched_inst_sides: set[tuple[str, str]] = set()

    for trade in open_trades:
        if trade.status != TradeStatus.OPEN:
            continue

        slot = trade.slot
        symbol = trade.symbol

        # Isolation stricte des modes : PAPER est géré par SqlitePaperRepository, LIVE est verrouillé
        if slot.trading_mode == TradingEnvironment.PAPER:
            continue
        if slot.trading_mode == TradingEnvironment.LIVE:
            logger.warning(
                "[STARTUP][%s][%s] Position LIVE ignorée (mode LIVE strictement verrouillé).",
                slot.slot_id,
                symbol,
            )
            continue

        # Si aucun adaptateur OKX Demo n'est actif (ex. démarrage en mode PAPER pur),
        # ne pas émettre d'appel réseau ni clôturer fictivement les enregistrements historiques.
        if adapter is None or not okx_fetch_ok:
            existing_trades = position_manager.all_for_slot(slot)
            if not any(
                (t is trade) or (t.id is not None and t.id == trade.id)
                for t in existing_trades
            ):
                position_manager.add(position=trade)
                restored_count += 1
            continue

        matched_pos = _match_okx_position(okx_positions, symbol, trade.side)

        if matched_pos is None:
            # CAS B : Position absente sur OKX Demo -> clôture externe synchronisée
            logger.info(
                "[STARTUP][%s][%s] Position absente sur OKX Demo. Synchronisation à CLOSED.",
                slot.slot_id,
                symbol,
            )
            trade.status = TradeStatus.CLOSED
            trade.closed_at = trade.closed_at or datetime.now(timezone.utc)
            trade.exit_reason = trade.exit_reason or "EXTERNAL_SYNC"

            if getattr(trade, "exchange_close_order_id", None):
                try:
                    summary = await adapter.get_execution_summary(
                        symbol=symbol,
                        order_id=trade.exchange_close_order_id,
                    )
                    if summary.confirmed:
                        if summary.avg_price is not None:
                            trade.exit_price = summary.avg_price
                        if summary.closed_pnl is not None:
                            trade.net_pnl = summary.closed_pnl
                            trade.pnl = summary.closed_pnl
                            trade.pnl_source = "EXCHANGE_CONFIRMED"
                        if summary.exec_time is not None:
                            trade.closed_at = summary.exec_time
                except Exception:
                    pass

            trade.pnl_source = trade.pnl_source or "INCOMPLETE"
            try:
                await trade_repository.update(trade=trade)
            except Exception as exc:
                logger.warning(
                    "[STARTUP][%s][%s] Échec mise à jour TradeRepository lors du resync : %s",
                    slot.slot_id,
                    symbol,
                    exc,
                )
            continue

        matched_inst_sides.add((matched_pos.inst_id, matched_pos.net_side))

        # CAS C : Vérifier la cohérence de quantité entre TradeRepository et OKX Demo
        local_qty = Decimal(str(trade.quantity))
        if abs(matched_pos.base_quantity - local_qty) > Decimal("0.00000001"):
            logger.warning(
                "[STARTUP][%s][%s] Divergence de quantité détectée : local=%s vs OKX=%s (alignement sur OKX).",
                slot.slot_id,
                symbol,
                local_qty,
                matched_pos.base_quantity,
            )
            trade.quantity = matched_pos.base_quantity

        # Vérifier la présence des protections conditionnelles SL / TP sur OKX Demo
        prot_algos = _find_protective_algos_for_position(okx_algos, matched_pos)
        confirmed_sl = next((a.sl_trigger_px for a in prot_algos if a.sl_trigger_px is not None), None)
        confirmed_tp = next((a.tp_trigger_px for a in prot_algos if a.tp_trigger_px is not None), None)
        has_sl_algo = confirmed_sl is not None
        has_tp_algo = confirmed_tp is not None
        if not has_sl_algo or not has_tp_algo:
            logger.warning(
                "[STARTUP][%s][%s] Protection conditionnelle OKX incomplète (SL=%s, TP=%s) — "
                "tentative unique de réinstallation.",
                slot.slot_id,
                symbol,
                has_sl_algo,
                has_tp_algo,
            )
            missing_sl = trade.stop_loss if not has_sl_algo else None
            missing_tp = trade.take_profit if not has_tp_algo else None
            reinstall_ok = False
            try:
                outcome = await adapter.modify_sl_tp(
                    symbol=matched_pos.inst_id,
                    stop_loss=missing_sl,
                    take_profit=missing_tp,
                    side=trade.side,
                )
                reinstall_ok = bool(outcome.succeeded)
            except Exception as exc:
                logger.error(
                    "[STARTUP][%s][%s] Échec de la réinstallation des protections OKX : %s",
                    slot.slot_id,
                    symbol,
                    exc,
                )
            if reinstall_ok:
                try:
                    refreshed_algos = await adapter.get_pending_conditional_orders(
                        symbol=matched_pos.inst_id
                    )
                    refreshed_prot = _find_protective_algos_for_position(refreshed_algos, matched_pos)
                    confirmed_sl = next(
                        (a.sl_trigger_px for a in refreshed_prot if a.sl_trigger_px is not None),
                        confirmed_sl,
                    )
                    confirmed_tp = next(
                        (a.tp_trigger_px for a in refreshed_prot if a.tp_trigger_px is not None),
                        confirmed_tp,
                    )
                except Exception as exc:
                    logger.error(
                        "[STARTUP][%s][%s] Échec revérification des protections OKX : %s",
                        slot.slot_id,
                        symbol,
                        exc,
                    )
                    confirmed_sl = None if not has_sl_algo else confirmed_sl
                    confirmed_tp = None if not has_tp_algo else confirmed_tp

            if confirmed_sl is None or confirmed_tp is None:
                logger.critical(
                    "[STARTUP][%s][%s] POSITION NON PROTÉGÉE après tentative de secours — "
                    "alerte critique et déclenchement fermeture d'urgence.",
                    slot.slot_id,
                    symbol,
                )
                if orchestrator is not None and hasattr(orchestrator, "on_exchange_error"):
                    side_str = trade.side.value if hasattr(trade.side, "value") else str(trade.side)
                    try:
                        await orchestrator.on_exchange_error(
                            slot=slot,
                            symbol=symbol,
                            side=side_str,
                            action_type="CRITICAL Unprotected Position at Startup",
                            requested=float(trade.stop_loss),
                            current=None,
                            error=f"Protection OKX incomplète (SL={confirmed_sl is not None}, TP={confirmed_tp is not None}).",
                        )
                    except Exception:
                        pass
                try:
                    await adapter.close_position(
                        slot_id=slot.slot_id,
                        symbol=matched_pos.inst_id,
                        position_side=trade.side,
                        base_quantity=matched_pos.base_quantity,
                        client_trade_uid=trade.client_trade_uid,
                        cancel_pending_algos=True,
                    )
                except Exception as exc:
                    logger.critical(
                        "[STARTUP][%s][%s] Échec fermeture d'urgence au démarrage : %s",
                        slot.slot_id,
                        symbol,
                        exc,
                    )
            else:
                trade.stop_loss = confirmed_sl
                trade.take_profit = confirmed_tp
                logger.info(
                    "[STARTUP][%s][%s] Protections SL/TP OKX Demo restaurées et vérifiées (SL=%s, TP=%s).",
                    slot.slot_id,
                    symbol,
                    trade.stop_loss,
                    trade.take_profit,
                )
        else:
            trade.stop_loss = confirmed_sl
            trade.take_profit = confirmed_tp
            logger.info(
                "[STARTUP][%s][%s] Protections SL/TP OKX Demo vérifiées (SL=%s, TP=%s).",
                slot.slot_id,
                symbol,
                trade.stop_loss,
                trade.take_profit,
            )

        # Idempotence dans PositionManager
        existing_trades = position_manager.all_for_slot(slot)
        if not any(
            (t is trade) or (t.id is not None and t.id == trade.id)
            for t in existing_trades
        ):
            position_manager.add(position=trade)
            restored_count += 1

        # Synchroniser l'état du slot dans SlotOrchestrator si nécessaire
        if orchestrator is not None and hasattr(orchestrator, "get_slot_context"):
            ctx = orchestrator.get_slot_context(slot.slot_id)
            if ctx is not None:
                from core.slot_orchestrator import SlotRuntimeState

                if ctx.state == SlotRuntimeState.STOPPED:
                    # Un slot arrêté qui détient encore une position ouverte passe en STOP_PENDING
                    # afin d'assurer la surveillance SL/TP jusqu'à clôture complète.
                    ctx.state = SlotRuntimeState.STOP_PENDING
                    logger.info(
                        "[STARTUP][%s] Slot avec position restaurée basculé STOPPED -> STOP_PENDING.",
                        slot.slot_id,
                    )

    # Signaler toute position ouverte sur OKX Demo non référencée dans TradeRepository (sans écraser ni fermer)
    if okx_fetch_ok:
        for pos in okx_positions:
            if (pos.inst_id, pos.net_side) not in matched_inst_sides:
                logger.warning(
                    "[STARTUP][OKX] Position OKX Demo non suivie localement détectée sur %s (%s, contrats=%s).",
                    pos.inst_id,
                    pos.net_side,
                    pos.contracts,
                )

    return restored_count

