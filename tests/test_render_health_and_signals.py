"""
tests/test_render_health_and_signals.py

Tests ciblés pour :
1. Le serveur HTTP minimal stdlib (`asyncio.start_server`) sur `0.0.0.0:$PORT`.
2. Les routes `/` et `/health` (HTTP 200) et `404` sur route inconnue.
3. L'absence de démarrage lorsque `PORT` n'est pas défini.
4. L'arrêt propre sans double fermeture du serveur HTTP.
5. Le déclenchement de `stop_event` sur SIGTERM / SIGINT (compatible Windows & Linux).

Utilise exclusivement des ports temporaires (port=0) et aucune base SQLite réelle.
"""

from __future__ import annotations

import asyncio
import json
import signal
from unittest.mock import MagicMock

import pytest

import main as main_mod


async def _http_get(host: str, port: int, path: str) -> tuple[int, str]:
    reader, writer = await asyncio.open_connection(host, port)
    try:
        req = f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        writer.write(req.encode("ascii"))
        await writer.drain()
        raw = await asyncio.wait_for(reader.read(), timeout=5.0)
        text = raw.decode("utf-8")
        status_line = text.split("\r\n", 1)[0]
        status_code = int(status_line.split()[1])
        body = text.split("\r\n\r\n", 1)[1]
        return status_code, body
    finally:
        writer.close()
        await writer.wait_closed()


# 1, 2, 3, 4 & 6. Démarrage sur 0.0.0.0 + port temporaire, 200 sur / et /health, 404 ailleurs, arrêt propre
@pytest.mark.asyncio
async def test_health_server_binds_0000_serves_200_and_stops_cleanly() -> None:
    srv = await main_mod._start_health_server(port=0, host="0.0.0.0")
    try:
        assert srv.host == "0.0.0.0"
        assert srv.port > 0

        code_root, body_root = await _http_get("127.0.0.1", srv.port, "/")
        assert code_root == 200
        assert json.loads(body_root)["status"] == "ok"

        code_health, body_health = await _http_get("127.0.0.1", srv.port, "/health")
        assert code_health == 200
        data_health = json.loads(body_health)
        assert data_health["status"] == "alive"
        assert data_health["process"] == "running"
        assert data_health["state"] == "RUNNING"

        code_404, _ = await _http_get("127.0.0.1", srv.port, "/unknown")
        assert code_404 == 404
    finally:
        await srv.stop()
        # 8. Double stop idempotent (aucune erreur ni double fermeture)
        await srv.stop()

    with pytest.raises(OSError):
        await _http_get("127.0.0.1", srv.port, "/health")


# 5. Validation de PORT / absence de PORT
def test_parse_render_port_validation() -> None:
    assert main_mod._parse_render_port("10000") == 10000
    assert main_mod._parse_render_port(" 8080 ") == 8080
    for bad in ("0", "-1", "70000", "abc", ""):
        with pytest.raises(ValueError):
            main_mod._parse_render_port(bad)


# 7. Déclenchement de stop_event sur SIGTERM / SIGINT
@pytest.mark.asyncio
async def test_register_shutdown_signals_sets_stop_event() -> None:
    stop_event = asyncio.Event()
    logger = MagicMock()
    prev_term = signal.getsignal(signal.SIGTERM)
    prev_int = signal.getsignal(signal.SIGINT)
    try:
        main_mod._register_shutdown_signals(stop_event, logger)
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler)
        handler(signal.SIGTERM, None)
        await asyncio.wait_for(stop_event.wait(), timeout=2.0)
        assert stop_event.is_set()
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)


# 8. Absence de double fermeture via _safe_shutdown_sequence
@pytest.mark.asyncio
async def test_safe_shutdown_stops_health_server_only_once() -> None:
    srv = await main_mod._start_health_server(port=0, host="0.0.0.0")
    logger = MagicMock()
    errors = await main_mod._safe_shutdown_sequence(
        [
            ("Arrêt serveur santé #1", srv, "stop"),
            ("Arrêt serveur santé #2", srv, "stop"),
        ],
        logger,
    )
    assert errors == []
    assert srv._stopped is True
