"""
tests/test_telegram_webhook.py

Tests ciblés pour le support double mode Telegram (`polling` par défaut / `webhook` Render Free) :
- Mode polling par défaut.
- Mode webhook + validation stricte URL/secret.
- Validation `X-Telegram-Bot-Api-Secret-Token` (`hmac.compare_digest`).
- Rejet HTTP 403 sans secret ou secret invalide.
- JSON invalide (400).
- Corps > 1 Mio (413).
- Déduplication bornée des `update_id`.
- File d'attente bornée pendant STARTING + saturation (503 pour retry Telegram).
- Drain FIFO après passage READY.
- Arrêt propre sans appel à `delete_webhook()`.
- Présence du bouton `🔄 Actualiser l'état / Flux`.
"""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock, patch

import pytest

from config.settings import resolve_telegram_mode, validate_telegram_webhook_config
import main as main_mod
from telegram.bot import TelegramBot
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


# 1. Configuration polling / webhook & validation stricte
def test_telegram_mode_and_webhook_config_validation() -> None:
    assert resolve_telegram_mode(None) in ("polling", "webhook")
    assert resolve_telegram_mode("polling") == "polling"
    assert resolve_telegram_mode("WEBHOOK") == "webhook"
    with pytest.raises(ValueError):
        resolve_telegram_mode("invalid")

    # Mode polling n'exige pas URL/secret
    validate_telegram_webhook_config(mode="polling", webhook_url="", webhook_secret="")

    # Mode webhook exige HTTPS + secret >= 16 caractères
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


# 2. HTTP POST /telegram/webhook : 403, 400, 413, 200, 503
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
        # GET / et /health reflètent l'état STARTING
        code, body = await _http_request(srv.port, "GET", "/health")
        assert code == 200 and body["state"] == "STARTING"

        # Secret absent -> 403
        code, _ = await _http_request(srv.port, "POST", "/telegram/webhook", body=b'{"update_id": 1}')
        assert code == 403

        # Secret invalide -> 403
        code, _ = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": "wrong-secret"},
            body=b'{"update_id": 1}',
        )
        assert code == 403

        # JSON invalide -> 400
        code, _ = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": _SECRET},
            body=b"{not-json",
        )
        assert code == 400

        # Corps > limite -> 413
        code, _ = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": _SECRET},
            body=b'{"x": "' + (b"a" * 2_000) + b'"}',
        )
        assert code == 413

        # Queue saturée -> 503 (retry Telegram)
        code, body = await _http_request(
            srv.port,
            "POST",
            "/telegram/webhook",
            headers={"X-Telegram-Bot-Api-Secret-Token": _SECRET},
            body=json.dumps({"update_id": 2, "force_full": True}).encode(),
        )
        assert code == 503 and body["status"] == "retry_later"

        # Valide -> 200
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


# 3. Déduplication bornée, file STARTING, saturation, drain READY, absence de delete_webhook()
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
        # Pendant STARTING : file de taille 2
        assert await bot.enqueue_webhook_update({"update_id": 100}) == "queued"
        assert await bot.enqueue_webhook_update({"update_id": 100}) == "duplicate"
        assert await bot.enqueue_webhook_update({"update_id": 101}) == "queued"
        # Saturation -> queue_full (et update_id 102 non bloqué pour retry)
        assert await bot.enqueue_webhook_update({"update_id": 102}) == "queue_full"
        assert 102 not in bot._seen_update_ids

        # Drain après READY
        drained = await bot.drain_pending_updates()
        assert drained == 2
        assert bot.process_webhook_update.await_count == 2

        # Maintenant 102 peut être accepté après libération de la file
        assert await bot.enqueue_webhook_update({"update_id": 102}) == "queued"

        # Arrêt propre : JAMAIS delete_webhook() en mode webhook
        await bot.stop()
        del_mock.assert_not_awaited()
        assert bot.is_webhook_ready is False


# 4. Bouton "Actualiser l'état / Flux" présent dans le dashboard menu
def test_dashboard_menu_contains_refresh_streams_button() -> None:
    buttons = [
        (btn.text, str(btn.callback_data or ""))
        for row in TelegramMenus.dashboard_menu().inline_keyboard
        for btn in row
    ]
    assert ("🔄 Actualiser l'état / Flux", "dash_streams") in buttons
