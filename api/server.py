"""
api/server.py

Gestionnaire asynchrone du serveur Uvicorn intégré à la boucle `asyncio` de Stark (Lot E6.3).
- Désactive l'écrasement des gestionnaires de signaux OS d'Uvicorn (`install_signal_handlers`)
  pour préserver l'arrêt propre de `main.py`.
- Démarre et s'arrête sans bloquer la boucle d'événements `asyncio` ni les workers du moteur.
- Garantit l'appel à `await container.aclose()` lors de l'arrêt pour libérer le pool de threads I/O.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from typing import Iterator, Optional

from fastapi import FastAPI
import uvicorn

from config import settings as app_settings

from api.app import create_api_app
from api.container import ApiRuntimeContainer

logger = logging.getLogger(__name__)


class _EmbeddedUvicornServer(uvicorn.Server):
    """
    Sous-classe d'`uvicorn.Server` désactivant l'installation des handlers de signaux
    (`install_signal_handlers` et `capture_signals`) afin de laisser la boucle
    principale de Stark gérer `SIGINT` / `SIGTERM`.
    """

    def install_signal_handlers(self) -> None:
        return

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield


class FastApiServerRunner:
    """
    Encapsule le cycle de vie (`start()` / `stop()`) du serveur HTTP FastAPI/Uvicorn
    au sein de la boucle `asyncio` existante de Stark.
    """

    def __init__(
        self,
        *,
        container: ApiRuntimeContainer,
        host: Optional[str] = None,
        port: Optional[int] = None,
        log_level: str = "warning",
    ) -> None:
        self._container = container
        self._host = (host or app_settings.FASTAPI_HOST).strip() or "127.0.0.1"
        self._port = int(port if port is not None else app_settings.FASTAPI_PORT)
        self._log_level = str(log_level or "warning").lower()
        self._app: FastAPI = create_api_app(container, close_container_on_shutdown=False)
        self._server: Optional[_EmbeddedUvicornServer] = None
        self._serve_task: Optional[asyncio.Task[None]] = None

    @property
    def app(self) -> FastAPI:
        return self._app

    @property
    def container(self) -> ApiRuntimeContainer:
        return self._container

    @property
    def host(self) -> str:
        return self._host

    @property
    def port(self) -> int:
        return self._port

    @property
    def is_running(self) -> bool:
        return (
            self._server is not None
            and bool(getattr(self._server, "started", False))
            and self._serve_task is not None
            and not self._serve_task.done()
        )

    async def start(self, *, startup_timeout_sec: float = 5.0) -> None:
        if self.is_running:
            return

        config = uvicorn.Config(
            app=self._app,
            host=self._host,
            port=self._port,
            loop="asyncio",
            log_level=self._log_level,
            access_log=False,
            lifespan="on",
        )
        self._server = _EmbeddedUvicornServer(config=config)
        self._serve_task = asyncio.create_task(
            self._server.serve(),
            name="StarkFastApiUvicornServer",
        )

        deadline = time.monotonic() + max(0.2, float(startup_timeout_sec))
        while time.monotonic() < deadline:
            if self._server.started:
                logger.info(
                    "Serveur FastAPI Read-Only démarré sur http://%s:%d",
                    self._host,
                    self._port,
                )
                return
            if self._serve_task.done():
                exc = self._serve_task.exception()
                if exc is not None:
                    raise exc
                raise RuntimeError("Le serveur Uvicorn s'est arrêté prématurément au démarrage.")
            await asyncio.sleep(0.01)

        raise TimeoutError(
            f"Le serveur FastAPI n'a pas confirmé son démarrage en {startup_timeout_sec:.1f}s."
        )

    async def stop(self, *, shutdown_timeout_sec: float = 5.0) -> None:
        try:
            if self._server is not None:
                self._server.should_exit = True

            if self._serve_task is not None:
                if not self._serve_task.done():
                    try:
                        await asyncio.wait_for(
                            self._serve_task,
                            timeout=max(0.2, float(shutdown_timeout_sec)),
                        )
                    except asyncio.TimeoutError:
                        self._serve_task.cancel()
                        try:
                            await self._serve_task
                        except (asyncio.CancelledError, Exception):
                            pass
                    except (asyncio.CancelledError, Exception):
                        pass
                self._serve_task = None
            self._server = None
        finally:
            await self._container.aclose()
            logger.info("Serveur FastAPI Read-Only et ApiRuntimeContainer arrêtés proprement.")
