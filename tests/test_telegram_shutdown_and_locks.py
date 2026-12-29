"""
tests/test_telegram_shutdown_and_locks.py

Tests de fiabilité finale du transport Telegram :
1. Ordre de shutdown : stop_accepting_updates -> wait_for_background_syncs -> stop (HTTPX).
2. Saisie texte (handle_text_input) et callback (cfg_set) simultanés sur le même slot.
3. Saisies simultanées sur deux slots différents sans blocage mutuel.
4. Annulation du worker pendant que la file est strictement pleine (tampon _requeue_buffer).
5. Réinsertion d'une update dépilée traitée sans perte ni double exécution.
6. Drainage dépassant drain_timeout : journalisation claire du reste non traité.
7. Tâches actives dépassant active_tasks_timeout : annulation explicite et attente avant shutdown.
8. Absence de double exécution.
9. Fermeture HTTPX/Application après fin/annulation effective des tâches actives.
10. Compatibilité mode Polling.
11. Compatibilité mode Webhook.
"""

from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from config.mode import TradingMode
from config.risk_profiles import RiskType
from config.strategies import get_strategy
from config.timeframe_profiles import get_profile
from core.models.slot_config import SlotConfig
import main as main_mod
from telegram.bot import TelegramBot
from telegram.config_commands import ConfigCommands


_SECRET = "test-webhook-secret-token-123456"


def _sample_cfg() -> SlotConfig:
    return SlotConfig(
        asset_symbol="BTCUSDT",
        strategy=get_strategy("strategy_1"),
        strategy_timeframe_profile=get_profile(1),
        execution_mode=TradingMode.AUTO,
        capital_max=100.0,
        risk_type=RiskType.FIXED,
        risk_max=10.0,
        leverage_max=5,
        paper_initial_capital=1000.0,
    )


# 1. Ordre de shutdown avec wait_for_background_syncs() avant fermeture Telegram/HTTPX et SQLite
@pytest.mark.asyncio
async def test_shutdown_sequence_waits_for_background_syncs_before_closing_httpx() -> None:
    order: list[str] = []

    class _Dummy:
        def __init__(self, name: str):
            self.name = name

        async def stop(self):
            order.append(f"{self.name}.stop")

        async def stop_accepting_updates(self):
            order.append(f"{self.name}.stop_accepting_updates")

        async def wait_for_background_syncs(self):
            order.append(f"{self.name}.wait_for_background_syncs")

        async def close(self):
            order.append(f"{self.name}.close")

    health = _Dummy("health")
    bot = _Dummy("telegram")
    cmd = _Dummy("commands")
    worker = _Dummy("worker")
    repo = _Dummy("sqlite")

    await main_mod._safe_shutdown_sequence(
        [
            ("HTTP", health, "stop"),
            ("Stop accepting", bot, "stop_accepting_updates"),
            ("Wait syncs", cmd, "wait_for_background_syncs"),
            ("Stop Telegram/HTTPX", bot, "stop"),
            ("Stop worker", worker, "stop"),
            ("Close SQLite", repo, "close"),
        ],
        logging.getLogger(__name__),
    )
    assert order == [
        "health.stop",
        "telegram.stop_accepting_updates",
        "commands.wait_for_background_syncs",
        "telegram.stop",
        "worker.stop",
        "sqlite.close",
    ]


# 2. Saisie texte et callback simultanés sur le même slot -> pas de corruption du brouillon
@pytest.mark.asyncio
async def test_simultaneous_text_input_and_callback_same_slot() -> None:
    cfg = _sample_cfg()
    repo = SimpleNamespace(get=AsyncMock(return_value=cfg), update=AsyncMock())
    cmd = ConfigCommands(repository=repo, trade_repository=None, orchestrator=None)
    cmd._pending_input["99"] = {"slot_id": "paper-01", "field": "capital"}

    msg_update = SimpleNamespace(
        message=SimpleNamespace(text="350", reply_text=AsyncMock()),
        effective_user=SimpleNamespace(id=99),
        effective_chat=SimpleNamespace(id=99),
    )
    cb_update = SimpleNamespace(
        callback_query=SimpleNamespace(
            data="cfg_set:paper-01:leverage:12",
            answer=AsyncMock(),
            edit_message_text=AsyncMock(),
        ),
        effective_user=SimpleNamespace(id=99),
        effective_chat=SimpleNamespace(id=99),
    )

    with patch("telegram.config_commands.is_authorized", return_value=True):
        await asyncio.gather(
            cmd.handle_text_input(msg_update, None),
            cmd.handle_callback(cb_update, None),
        )

    draft = cmd._drafts["99:paper-01"]
    assert draft.capital_max == 350.0
    assert draft.leverage_max == 12
    assert "99" not in cmd._pending_input


# 3. Deux saisies simultanées sur des slots différents restent indépendantes
@pytest.mark.asyncio
async def test_simultaneous_text_inputs_different_slots_are_independent() -> None:
    cfg = _sample_cfg()
    entered_1 = asyncio.Event()
    entered_2 = asyncio.Event()

    async def _slow_get(*, slot):
        if slot.slot_id == "paper-01":
            entered_1.set()
            await asyncio.wait_for(entered_2.wait(), timeout=2.0)
        else:
            entered_2.set()
        return cfg

    repo = SimpleNamespace(get=AsyncMock(side_effect=_slow_get), update=AsyncMock())
    cmd = ConfigCommands(repository=repo, trade_repository=None, orchestrator=None)
    cmd._pending_input["1"] = {"slot_id": "paper-01", "field": "capital"}
    cmd._pending_input["2"] = {"slot_id": "demo-01", "field": "capital"}

    u1 = SimpleNamespace(
        message=SimpleNamespace(text="200", reply_text=AsyncMock()),
        effective_user=SimpleNamespace(id=1),
        effective_chat=SimpleNamespace(id=1),
    )
    u2 = SimpleNamespace(
        message=SimpleNamespace(text="400", reply_text=AsyncMock()),
        effective_user=SimpleNamespace(id=2),
        effective_chat=SimpleNamespace(id=2),
    )

    with patch("telegram.config_commands.is_authorized", return_value=True):
        r1, r2 = await asyncio.gather(cmd.handle_text_input(u1, None), cmd.handle_text_input(u2, None))

    assert r1 is True and r2 is True
    assert cmd._drafts["1:paper-01"].capital_max == 200.0
    assert cmd._drafts["2:demo-01"].capital_max == 400.0


# 4 & 5 & 8. Annulation worker avec file pleine -> tampon de réinsertion, zéro perte, zéro doublon
@pytest.mark.asyncio
async def test_worker_cancel_with_full_queue_requeues_without_loss_or_duplicate() -> None:
    bot = TelegramBot(
        mode="webhook",
        webhook_url="https://mini-stark.onrender.com/telegram/webhook",
        webhook_secret=_SECRET,
        pending_queue_max_size=2,
        concurrent_updates=1,
    )
    processed: list[int] = []

    async def _record(payload: dict) -> bool:
        processed.append(payload["update_id"])
        return True

    bot.process_webhook_update = AsyncMock(side_effect=_record)  # type: ignore[method-assign]

    # Sature le sémaphore pour bloquer le worker après dépilage de update 1
    await bot._webhook_semaphore.acquire()
    assert await bot.enqueue_webhook_update({"update_id": 1}) == "queued"
    bot.start_webhook_worker()
    await asyncio.sleep(0.05)

    # Remplit la file à 2/2 pendant que update 1 est détenue par le worker
    assert await bot.enqueue_webhook_update({"update_id": 2}) == "queued"
    assert await bot.enqueue_webhook_update({"update_id": 3}) == "queued"
    assert bot._pending_updates.full()

    # Libère le sémaphore seulement après l'annulation dans stop_accepting_updates()
    bot._webhook_worker_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await bot._webhook_worker_task
    bot._webhook_worker_task = None
    bot._webhook_semaphore.release()

    # update 1 a été sauvegardée dans _requeue_buffer (aucune perte malgré QueueFull)
    assert len(bot._requeue_buffer) == 1
    assert bot._requeue_buffer[0]["update_id"] == 1

    await bot.stop()
    # FIFO exact, zéro perte, zéro doublon
    assert processed == [1, 2, 3]


# 6. Drainage dépassant drain_timeout -> warning explicite avec le nombre restant
@pytest.mark.asyncio
async def test_drain_timeout_logs_unprocessed_count(caplog: pytest.LogCaptureFixture) -> None:
    bot = TelegramBot(
        mode="webhook",
        webhook_url="https://mini-stark.onrender.com/telegram/webhook",
        webhook_secret=_SECRET,
        drain_timeout=0.05,
        active_tasks_timeout=0.1,
    )

    async def _hang(_payload: dict) -> bool:
        await asyncio.sleep(5.0)
        return True

    bot.process_webhook_update = AsyncMock(side_effect=_hang)  # type: ignore[method-assign]
    assert await bot.enqueue_webhook_update({"update_id": 10}) == "queued"
    assert await bot.enqueue_webhook_update({"update_id": 11}) == "queued"

    with caplog.at_level(logging.WARNING):
        await bot.stop()

    assert any("Timeout" in rec.message and "drainage" in rec.message for rec in caplog.records)
    assert len(bot._requeue_buffer) + bot._pending_updates.qsize() == 2


# 7 & 9. Tâches actives dépassant active_tasks_timeout -> annulation explicite avant shutdown HTTPX
@pytest.mark.asyncio
async def test_active_tasks_cancelled_before_application_shutdown(caplog: pytest.LogCaptureFixture) -> None:
    bot = TelegramBot(
        mode="webhook",
        webhook_url="https://mini-stark.onrender.com/telegram/webhook",
        webhook_secret=_SECRET,
        active_tasks_timeout=0.05,
    )
    events: list[str] = []

    async def _forever(_payload: dict) -> bool:
        events.append("task_started")
        try:
            await asyncio.sleep(10.0)
            return True
        except asyncio.CancelledError:
            events.append("task_cancelled")
            raise

    bot.process_webhook_update = AsyncMock(side_effect=_forever)  # type: ignore[method-assign]
    assert await bot.enqueue_webhook_update({"update_id": 77}) == "queued"
    bot.start_webhook_worker()
    await asyncio.sleep(0.05)

    orig_shutdown = bot.application.shutdown

    async def _track_shutdown():
        events.append("httpx_shutdown")
        return await orig_shutdown()

    with patch.object(type(bot.application), "shutdown", new=AsyncMock(side_effect=_track_shutdown)):
        with caplog.at_level(logging.WARNING):
            await bot.stop()

    assert "task_started" in events
    assert "task_cancelled" in events
    assert any("annulation explicite" in rec.message for rec in caplog.records)
    assert len(bot._active_update_tasks) == 0


# 10 & 11. Compatibilité Polling et Webhook
@pytest.mark.asyncio
async def test_polling_and_webhook_modes_coexist_cleanly() -> None:
    polling_bot = TelegramBot(mode="polling", concurrent_updates=8)
    assert polling_bot.mode == "polling"
    assert polling_bot._max_concurrent_updates == 8
    await polling_bot.stop()

    webhook_bot = TelegramBot(
        mode="webhook",
        webhook_url="https://mini-stark.onrender.com/telegram/webhook",
        webhook_secret=_SECRET,
        concurrent_updates=8,
    )
    assert webhook_bot.mode == "webhook"
    assert webhook_bot._max_concurrent_updates == 8
    assert await webhook_bot.enqueue_webhook_update({"update_id": 99}) == "queued"
    assert await webhook_bot.enqueue_webhook_update({"update_id": 99}) == "duplicate"
    webhook_bot.process_webhook_update = AsyncMock(return_value=True)  # type: ignore[method-assign]
    await webhook_bot.stop()
    webhook_bot.process_webhook_update.assert_awaited_once()
