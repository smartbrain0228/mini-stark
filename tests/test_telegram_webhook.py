"""
tests/test_telegram_webhook.py

Tests ciblés pour le transport Telegram Webhook passif et la réactivité des boutons :
1. Un handler lent ne bloque pas la réponse HTTP 200 du Webhook.
2. Une mise à jour acceptée est traitée par le worker Telegram indépendant.
3. Deux callbacks indépendants s'exécutent en parallèle sans blocage mutuel.
4. Deux clics rapides sur le même slot ne corrompent pas le brouillon (verrou par slot).
5. `manual_confirm:` acquitte immédiatement `query.answer()` avant `confirm_manual_signal()`.
6. `cfg_save:` confirme l'enregistrement immédiatement sans attendre le warm-up REST OKX.
7. La synchronisation OKX en arrière-plan se termine correctement et met à jour le message.
8. Une file saturée retourne HTTP 503 pour retry Telegram.
9. Les doublons `update_id` sont détectés (`duplicate`, HTTP 200).
10. Le shutdown draine les mises à jour acceptées et attend les tâches en vol.
11. Le mode Polling reste fonctionnel par défaut avec `concurrent_updates` activé.
12. Le mode Webhook ne supprime jamais le webhook (`delete_webhook()` non appelé).
"""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from config.settings import resolve_telegram_mode, validate_telegram_webhook_config
from core.slot_registry import get_slot
import main as main_mod
from telegram.bot import TelegramBot
from telegram.config_commands import ConfigCommands
from telegram.menus import TelegramMenus


_SECRET = "test-webhook-secret-token-123456"


async def _http_request(
    port: int,
    method: str,
    path: str,
    *,
    headers: dict[str, str] | None = None,
    body: bytes = b"",
) -> tuple[int, dict]:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    try:
        hdrs = {"Host": "localhost", "Connection": "close"}
        if body:
            hdrs["Content-Length"] = str(len(body))
            hdrs["Content-Type"] = "application/json"
        if headers:
            hdrs.update(headers)
        head = f"{method} {path} HTTP/1.1\r\n" + "".join(f"{k}: {v}\r\n" for k, v in hdrs.items()) + "\r\n"
        writer.write(head.encode("latin-1") + body)
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), timeout=5.0)
        text = raw.decode("utf-8")
        status_code = int(text.split("\r\n", 1)[0].split()[1])
        payload = json.loads(text.split("\r\n\r\n", 1)[1])
        return status_code, payload
    finally:
        writer.close()
        await writer.wait_closed()


def test_telegram_mode_and_webhook_config_validation() -> None:
    assert resolve_telegram_mode(None) in ("polling", "webhook")
    assert resolve_telegram_mode("polling") == "polling"
    assert resolve_telegram_mode("WEBHOOK") == "webhook"
    with pytest.raises(ValueError):
        resolve_telegram_mode("invalid")

    validate_telegram_webhook_config(mode="polling", webhook_url="", webhook_secret="")
    validate_telegram_webhook_config(
        mode="webhook",
        webhook_url="https://mini-stark.onrender.com/telegram/webhook",
        webhook_secret=_SECRET,
    )
    with pytest.raises(ValueError):
        validate_telegram_webhook_config(mode="webhook", webhook_url="http://insecure", webhook_secret=_SECRET)
    with pytest.raises(ValueError):
        validate_telegram_webhook_config(mode="webhook", webhook_url="", webhook_secret=_SECRET)
    with pytest.raises(ValueError):
        validate_telegram_webhook_config(
            mode="webhook",
            webhook_url="https://mini-stark.onrender.com/telegram/webhook",
            webhook_secret="short",
        )


@pytest.mark.asyncio
async def test_webhook_http_security_and_validation() -> None:
    state = {"value": "STARTING"}
    received: list[dict] = []

    async def _handler(data: dict) -> str:
        if data.get("force_full"):
            return "queue_full"
        received.append(data)
        return "queued"

    srv = await main_mod._start_health_server(
        port=0,
        host="0.0.0.0",
        webhook_handler=_handler,
        webhook_secret=_SECRET,
        state_getter=lambda: state["value"],
        max_body_bytes=1_024,
    )
    try:
        code, body = await _http_request(srv.port, "GET", "/health")
        assert code == 200 and body["state"] == "STARTING"

        code, _ = await _http_request(srv.port, "POST", "/telegram/webhook", body=b'{"update_id": 1}')
        assert code == 403

        code, _ = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": "wrong-secret"},
            body=b'{"update_id": 1}',
        )
        assert code == 403

        code, _ = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": _SECRET},
            body=b"{not-json",
        )
        assert code == 400

        code, _ = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": _SECRET},
            body=b'{"x": "' + (b"a" * 2_000) + b'"}',
        )
        assert code == 413

        code, body = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": _SECRET},
            body=json.dumps({"update_id": 2, "force_full": True}).encode(),
        )
        assert code == 503 and body["status"] == "retry_later"

        code, body = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": _SECRET},
            body=json.dumps({"update_id": 3}).encode(),
        )
        assert code == 200 and body["outcome"] == "queued"
        assert received == [{"update_id": 3}]
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_webhook_passive_http_200_not_blocked_by_slow_handler() -> None:
    bot = TelegramBot(
        mode="webhook",
        webhook_url="https://mini-stark.onrender.com/telegram/webhook",
        webhook_secret=_SECRET,
        pending_queue_max_size=10,
        concurrent_updates=4,
    )
    processed: list[int] = []
    started = asyncio.Event()
    release = asyncio.Event()

    async def _slow_process(payload: dict) -> bool:
        started.set()
        await release.wait()
        processed.append(payload["update_id"])
        return True

    bot.process_webhook_update = AsyncMock(side_effect=_slow_process)  # type: ignore[method-assign]
    bot.start_webhook_worker()

    srv = await main_mod._start_health_server(
        port=0,
        host="0.0.0.0",
        webhook_handler=bot.enqueue_webhook_update,
        webhook_secret=_SECRET,
        state_getter=lambda: "READY",
    )
    try:
        t0 = time.monotonic()
        code, body = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": _SECRET},
            body=json.dumps({"update_id": 501}).encode(),
        )
        elapsed = time.monotonic() - t0
        assert code == 200 and body["outcome"] == "queued"
        assert elapsed < 0.5

        await asyncio.wait_for(started.wait(), timeout=2.0)
        assert processed == []

        release.set()
        await bot.stop()
        assert processed == [501]
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_two_independent_callbacks_run_concurrently() -> None:
    bot = TelegramBot(
        mode="webhook",
        webhook_url="https://mini-stark.onrender.com/telegram/webhook",
        webhook_secret=_SECRET,
        pending_queue_max_size=10,
        concurrent_updates=4,
    )
    first_entered = asyncio.Event()
    second_entered = asyncio.Event()
    done_order: list[int] = []

    async def _concurrent_process(payload: dict) -> bool:
        uid = payload["update_id"]
        if uid == 1:
            first_entered.set()
            await asyncio.wait_for(second_entered.wait(), timeout=2.0)
        else:
            second_entered.set()
        done_order.append(uid)
        return True

    bot.process_webhook_update = AsyncMock(side_effect=_concurrent_process)  # type: ignore[method-assign]
    bot.start_webhook_worker()

    assert await bot.enqueue_webhook_update({"update_id": 1}) == "queued"
    assert await bot.enqueue_webhook_update({"update_id": 2}) == "queued"

    await asyncio.wait_for(first_entered.wait(), timeout=2.0)
    await asyncio.wait_for(second_entered.wait(), timeout=2.0)
    await bot.stop()
    assert sorted(done_order) == [1, 2]


@pytest.mark.asyncio
async def test_telegram_bot_webhook_queue_dedup_drain_and_no_delete() -> None:
    bot = TelegramBot(
        mode="webhook",
        webhook_url="https://mini-stark.onrender.com/telegram/webhook",
        webhook_secret=_SECRET,
        dedup_max_size=10,
        pending_queue_max_size=2,
    )
    bot.process_webhook_update = AsyncMock(return_value=True)  # type: ignore[method-assign]
    del_mock = AsyncMock()

    with patch.object(type(bot.bot), "delete_webhook", new=del_mock):
        assert await bot.enqueue_webhook_update({"update_id": 100}) == "queued"
        assert await bot.enqueue_webhook_update({"update_id": 100}) == "duplicate"
        assert await bot.enqueue_webhook_update({"update_id": 101}) == "queued"
        assert await bot.enqueue_webhook_update({"update_id": 102}) == "queue_full"
        assert 102 not in bot._seen_update_ids

        drained = await bot.drain_pending_updates()
        assert drained == 2
        assert bot.process_webhook_update.await_count == 2

        # Queue accepte 102 et shutdown le draine proprement sans perte silencieuse
        assert await bot.enqueue_webhook_update({"update_id": 102}) == "queued"
        await bot.stop()
        assert bot.process_webhook_update.await_count == 3
        del_mock.assert_not_awaited()
        assert bot.is_webhook_ready is False


@pytest.mark.asyncio
async def test_polling_mode_keeps_concurrent_updates_and_no_webhook_worker() -> None:
    bot = TelegramBot(mode="polling", concurrent_updates=6)
    assert bot.mode == "polling"
    assert bot._webhook_worker_task is None
    assert bot._max_concurrent_updates == 6
    await bot.stop()


@pytest.mark.asyncio
async def test_manual_confirm_answers_query_before_execution() -> None:
    bot = TelegramBot(mode="webhook", webhook_url="https://mini-stark.onrender.com/telegram/webhook", webhook_secret=_SECRET)
    bot._chat_id = "12345"
    events: list[str] = []

    async def _answer(*args, **kwargs):
        events.append("answer")

    async def _confirm(pending_id: str):
        events.append(f"confirm:{pending_id}")
        return True

    orchestrator = SimpleNamespace(confirm_manual_signal=_confirm, reject_manual_signal=AsyncMock(return_value=True))
    bot.orchestrator = orchestrator

    query = SimpleNamespace(
        data="manual_confirm:sig-1",
        answer=AsyncMock(side_effect=_answer),
        message=SimpleNamespace(text="Signal READY"),
        edit_message_text=AsyncMock(),
        edit_message_reply_markup=AsyncMock(),
    )
    update = SimpleNamespace(
        callback_query=query,
        effective_user=SimpleNamespace(id=12345),
        effective_chat=SimpleNamespace(id=12345),
    )

    await bot._handle_manual_callback(update, None)
    assert events == ["answer", "confirm:sig-1"]
    query.edit_message_text.assert_awaited_once()


@pytest.mark.asyncio
async def test_cfg_save_confirms_immediately_and_syncs_in_background() -> None:
    slot = get_slot("paper-01")
    from config.mode import TradingMode
    from config.risk_profiles import RiskType
    from config.strategies import get_strategy
    from config.timeframe_profiles import get_profile
    from core.models.slot_config import SlotConfig

    cfg = SlotConfig(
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

    repo = SimpleNamespace(
        get=AsyncMock(return_value=cfg),
        update=AsyncMock(return_value=None),
    )
    sync_started = asyncio.Event()
    sync_release = asyncio.Event()
    sync_done = False

    async def _slow_sync():
        nonlocal sync_done
        sync_started.set()
        await sync_release.wait()
        sync_done = True

    spot_ws = SimpleNamespace(is_connected=True, sync_subscriptions=AsyncMock(side_effect=_slow_sync))
    futures_ws = SimpleNamespace(is_connected=True, sync_subscriptions=AsyncMock(return_value=None))
    registry = SimpleNamespace(update_slot=MagicMock())
    worker = SimpleNamespace(reconfigure_slot=AsyncMock(return_value=True))
    orchestrator = SimpleNamespace(reload_slot_config=AsyncMock(return_value=None), _paper_engine=None)

    cmd = ConfigCommands(repository=repo, trade_repository=None, orchestrator=orchestrator, spot_ws=spot_ws, futures_ws=futures_ws)
    cmd.set_websockets(spot_ws=spot_ws, futures_ws=futures_ws, registry=registry)
    cmd.set_worker(worker)

    query = SimpleNamespace(
        data="cfg_save:paper-01",
        answer=AsyncMock(),
        edit_message_text=AsyncMock(),
    )
    update = SimpleNamespace(
        callback_query=query,
        effective_user=SimpleNamespace(id=123),
        effective_chat=SimpleNamespace(id=123),
    )

    with patch("telegram.config_commands.is_authorized", return_value=True):
        t0 = time.monotonic()
        await cmd.handle_callback(update, None)
        elapsed = time.monotonic() - t0

    assert elapsed < 0.5
    # Message initial indique explicitement que la sync OKX est en cours
    first_edit_text = query.edit_message_text.await_args_list[0].kwargs["text"]
    assert "SYNCHRONISATION OKX EN COURS" in first_edit_text
    assert sync_done is False

    await asyncio.wait_for(sync_started.wait(), timeout=2.0)
    sync_release.set()
    await cmd.wait_for_background_syncs(timeout=5.0)
    assert sync_done is True
    worker.reconfigure_slot.assert_awaited_once()
    # Message final confirme la synchronisation terminée
    final_edit_text = query.edit_message_text.await_args_list[-1].kwargs["text"]
    assert "SYNCHRONISÉE" in final_edit_text


@pytest.mark.asyncio
async def test_rapid_taps_same_slot_preserve_draft_integrity() -> None:
    from config.mode import TradingMode
    from config.risk_profiles import RiskType
    from config.strategies import get_strategy
    from config.timeframe_profiles import get_profile
    from core.models.slot_config import SlotConfig

    cfg = SlotConfig(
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
    repo = SimpleNamespace(get=AsyncMock(return_value=cfg), update=AsyncMock())
    cmd = ConfigCommands(repository=repo, trade_repository=None, orchestrator=None)

    def _make_update(data: str):
        q = SimpleNamespace(data=data, answer=AsyncMock(), edit_message_text=AsyncMock())
        return SimpleNamespace(
            callback_query=q,
            effective_user=SimpleNamespace(id=77),
            effective_chat=SimpleNamespace(id=77),
        )

    with patch("telegram.config_commands.is_authorized", return_value=True):
        await asyncio.gather(
            cmd.handle_callback(_make_update("cfg_set:paper-01:leverage:10"), None),
            cmd.handle_callback(_make_update("cfg_set:paper-01:capital:250"), None),
        )

    draft = cmd._drafts["77:paper-01"]
    assert draft.leverage_max == 10
    assert draft.capital_max == 250.0


def test_dashboard_menu_contains_refresh_streams_button() -> None:
    buttons = [
        (btn.text, str(btn.callback_data or ""))
        for row in TelegramMenus.dashboard_menu().inline_keyboard
        for btn in row
    ]
    assert ("🔄 Actualiser l'état / Flux", "dash_streams") in buttons
