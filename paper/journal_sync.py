"""
paper/journal_sync.py

Worker asynchrone indépendant de synchronisation du journal PAPER (SQLite -> Supabase `trade_journal`).
- Totalement découplé de `PaperExecutionEngine`, de `ExchangeSyncWorker` et de `data/exchange_journal_outbox.db`.
- Synchronise exclusivement les trades PAPER clôturés (`paper_trade_journal WHERE synced_to_supabase = 0`).
- Appelle la fonction RPC atomique `public.upsert_trade_journal_safe` avec `pnl_source = 'PAPER_SIMULATED'`.
- Acquittement SQLite strictement après confirmation distante, backoff exponentiel (2s -> 60s), timeout 10s.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from decimal import Decimal
import logging
from typing import Any

from storage.supabase import SUPABASE

from .sqlite_repository import SqlitePaperRepository

logger = logging.getLogger(__name__)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _opt_dec_str(val: Any) -> str | None:
    if val is None or val == "":
        return None
    return str(Decimal(str(val)))


class PaperJournalSyncWorker:
    """
    Synchronise périodiquement les entrées clôturées de `paper_trade_journal`
    vers `public.trade_journal` dans Supabase.
    """

    def __init__(
        self,
        *,
        repository: SqlitePaperRepository,
        interval_sec: float = 10.0,
        batch_size: int = 50,
        request_timeout_sec: float = 10.0,
        initial_backoff_sec: float = 2.0,
        max_backoff_sec: float = 60.0,
        supabase_client: Any | None = None,
    ) -> None:
        self._repo = repository
        self._interval_sec = max(0.05, float(interval_sec))
        self._batch_size = max(1, int(batch_size))
        self._request_timeout_sec = max(1.0, float(request_timeout_sec))
        self._initial_backoff_sec = max(0.1, float(initial_backoff_sec))
        self._max_backoff_sec = max(self._initial_backoff_sec, float(max_backoff_sec))
        self._supabase_client = supabase_client

        self._running = False
        self._task: asyncio.Task[None] | None = None

        # Métriques observables obligatoires
        self.synced_total: int = 0
        self.sync_errors: int = 0
        self.consecutive_failures: int = 0
        self.unsynced_count: int = 0

    @property
    def is_running(self) -> bool:
        return self._running

    def _client(self) -> Any:
        return self._supabase_client if self._supabase_client is not None else SUPABASE.client

    @staticmethod
    def build_supabase_payload(row: dict[str, Any]) -> dict[str, Any]:
        """
        Convertit une ligne de `paper_trade_journal` en payload pour `upsert_trade_journal_safe`.
        Préserve la précision Decimal en chaîne pour les colonnes NUMERIC et préserve NULL != 0.
        """
        trade_id = str(row.get("trade_id") or "").strip()
        if not trade_id:
            raise ValueError("trade_id manquant dans paper_trade_journal.")

        entry_px = Decimal(str(row["entry_price"]))
        exit_px = Decimal(str(row["exit_price"]))
        qty = Decimal(str(row["quantity"]))
        gross_pnl = Decimal(str(row["gross_pnl"]))
        net_pnl = Decimal(str(row["net_pnl"]))
        entry_fee = Decimal(str(row["entry_fee"]))
        exit_fee = Decimal(str(row["exit_fee"]))
        total_fees = Decimal(str(row["total_fees"]))

        lev_raw = row.get("leverage")
        leverage: int | None = int(lev_raw) if lev_raw is not None else None

        pnl_percent_str: str | None = None
        roe_percent_str: str | None = None
        notional = entry_px * qty
        if notional > Decimal("0"):
            pnl_pct = (net_pnl / notional) * Decimal("100")
            pnl_percent_str = str(pnl_pct)
            if leverage is not None and leverage > 0:
                roe_percent_str = str(pnl_pct * Decimal(leverage))

        strat_raw = row.get("strategy")
        strategy = str(strat_raw).strip() if (strat_raw is not None and str(strat_raw).strip()) else None

        now_iso = _utc_now_iso()

        return {
            "trading_mode": "paper",
            "source_trade_id": trade_id,
            "client_trade_uid": trade_id,
            "slot_id": str(row["slot_id"]),
            "exchange": str(row.get("exchange") or "PAPER"),
            "market_type": str(row.get("market_type") or "FUTURES"),
            "symbol": str(row["symbol"]),
            "side": str(row["side"]),
            "strategy": strategy,
            "entry_price": str(entry_px),
            "exit_price": str(exit_px),
            "quantity": str(qty),
            "leverage": leverage,
            "initial_stop_loss": _opt_dec_str(row.get("initial_stop_loss")),
            "final_stop_loss": _opt_dec_str(row.get("final_stop_loss")),
            "take_profit": _opt_dec_str(row.get("take_profit")),
            "entry_fee": str(entry_fee),
            "exit_fee": str(exit_fee),
            "fees": str(total_fees),
            "gross_pnl": str(gross_pnl),
            "net_pnl": str(net_pnl),
            "pnl_percent": pnl_percent_str,
            "roe_percent": roe_percent_str,
            "risk_reward": _opt_dec_str(row.get("risk_reward")),
            "exit_reason": str(row["exit_reason"]) if row.get("exit_reason") else None,
            "pnl_source": "PAPER_SIMULATED",
            "result": str(row["result"]) if row.get("result") else None,
            "opened_at": str(row["opened_at"]) if row.get("opened_at") else None,
            "closed_at": str(row["closed_at"]) if row.get("closed_at") else None,
            "trade_duration_sec": float(row["trade_duration_sec"]) if row.get("trade_duration_sec") is not None else None,
            "exchange_order_id": None,
            "exchange_close_order_id": None,
            "exchange_position_id": None,
            "synced_at": now_iso,
            "updated_at": now_iso,
        }

    async def start(self) -> None:
        if self._running:
            return
        if self._supabase_client is None and not SUPABASE.is_connected:
            logger.info("[PaperJournalSyncWorker] Supabase non connecté : démarrage ignoré.")
            return
        self._running = True
        self._task = asyncio.create_task(self._run_loop(), name="PaperJournalSyncWorker")
        logger.info("[PaperJournalSyncWorker] Démarré (interval=%.1fs, batch=%d).", self._interval_sec, self._batch_size)

    async def stop(self) -> None:
        self._running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        logger.info("[PaperJournalSyncWorker] Arrêté proprement.")

    def compute_backoff_sec(self) -> float:
        if self.consecutive_failures <= 0:
            return self._interval_sec
        exp = min(self.consecutive_failures - 1, 6)
        return min(self._max_backoff_sec, self._initial_backoff_sec * (2 ** exp))

    async def _run_loop(self) -> None:
        while self._running:
            try:
                await self.sync_batch_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("[PaperJournalSyncWorker] Erreur boucle sync : %s", exc)
            sleep_sec = self.compute_backoff_sec() if self.consecutive_failures > 0 else self._interval_sec
            await asyncio.sleep(sleep_sec)

    async def sync_batch_once(self) -> int:
        """
        Lit un lot de trades PAPER clôturés non synchronisés (FIFO id ASC),
        appelle la RPC `upsert_trade_journal_safe`, et marque localement
        `synced_to_supabase = 1` uniquement pour les lignes confirmées.
        """
        rows = await self._repo.fetch_unsynced_journal_entries(limit=self._batch_size)
        if not rows:
            self.unsynced_count = await self._repo.count_unsynced_journal_entries()
            return 0

        client = self._client()
        confirmed_ids: list[int] = []
        had_error = False

        for row in rows:
            row_id = int(row["id"])
            try:
                payload = self.build_supabase_payload(row)
            except Exception as val_exc:
                self.sync_errors += 1
                had_error = True
                logger.error(
                    "[PaperJournalSyncWorker] Payload invalide ignoré (journal_id=%d) : %s",
                    row_id,
                    val_exc,
                )
                continue

            try:
                rpc_q = client.rpc("upsert_trade_journal_safe", {"payload": payload})
                await asyncio.wait_for(
                    asyncio.to_thread(rpc_q.execute),
                    timeout=self._request_timeout_sec,
                )
                confirmed_ids.append(row_id)
            except Exception as rpc_exc:
                self.sync_errors += 1
                had_error = True
                logger.warning(
                    "[PaperJournalSyncWorker] Échec RPC pour journal_id=%d (trade_id=%s) : %s",
                    row_id,
                    row.get("trade_id"),
                    rpc_exc,
                )

        if confirmed_ids:
            now_iso = _utc_now_iso()
            await self._repo.mark_journal_entries_synced(
                journal_ids=confirmed_ids,
                synced_at=now_iso,
            )
            self.synced_total += len(confirmed_ids)

        if had_error and not confirmed_ids:
            self.consecutive_failures += 1
        elif confirmed_ids:
            self.consecutive_failures = 0

        self.unsynced_count = await self._repo.count_unsynced_journal_entries()
        return len(confirmed_ids)
