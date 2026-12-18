"""
api/app.py

Factory de l'application FastAPI Read-Only de Stark (Lot E6.3).
- Configure CORS strictement limité aux origines autorisées (`FASTAPI_CORS_ORIGINS`).
- Intercepte et rejette tout secret ou token transmis dans les paramètres d'URL (`403 Forbidden`).
- Enregistre les gestionnaires centralisés d'exceptions (`401, 403, 404, 422, 429, 503, 500`).
- Monte exclusivement les routers READ-ONLY (`/api/v1/health`, `/auth`, `/dashboard`, `/journal`, `/analytics`, `/monitoring`).
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator, Optional
import uuid

from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware

from api.container import ApiRuntimeContainer
from api.exceptions import build_error_json_response, register_exception_handlers
from api.routers import (
    analytics_router,
    auth_router,
    dashboard_router,
    health_router,
    journal_router,
    monitoring_router,
)
from api.security import ForbiddenUrlCredentialError, reject_credentials_in_query_params


def create_api_app(
    container: Optional[ApiRuntimeContainer] = None,
    *,
    close_container_on_shutdown: bool = False,
) -> FastAPI:
    """
    Crée et configure une instance `FastAPI` adossée au `ApiRuntimeContainer` fourni.
    Ne démarre aucun serveur réseau par elle-même.
    """
    resolved_container = (
        container if container is not None else ApiRuntimeContainer.build()
    )

    @asynccontextmanager
    async def _lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        app_instance.state.container = resolved_container
        try:
            yield
        finally:
            if close_container_on_shutdown:
                await resolved_container.aclose()

    app = FastAPI(
        title="Stark Trading Bot — Read-Only API",
        version="1.0.0",
        docs_url=None,
        redoc_url=None,
        openapi_url="/api/v1/openapi.json",
        lifespan=_lifespan,
    )
    app.state.container = resolved_container

    cors_origins = list(resolved_container.security.cors_origins)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-API-Key", "X-Request-ID"],
        expose_headers=["X-Request-ID", "Retry-After"],
    )

    @app.middleware("http")
    async def _security_headers_and_url_guard(
        request: Request,
        call_next,
    ) -> Response:
        req_id = request.headers.get("X-Request-ID") or uuid.uuid4().hex
        request.state.request_id = req_id

        try:
            reject_credentials_in_query_params(request.query_params)
        except ForbiddenUrlCredentialError as exc:
            return build_error_json_response(
                request,
                status_code=403,
                code=exc.code,
                message=exc.message,
                details={"rejected_param": exc.param_name},
            )

        response: Response = await call_next(request)
        response.headers["X-Request-ID"] = req_id
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers.setdefault("Cache-Control", "no-store")
        return response

    register_exception_handlers(app)

    app.include_router(health_router)
    app.include_router(auth_router)
    app.include_router(dashboard_router)
    app.include_router(journal_router)
    app.include_router(analytics_router)
    app.include_router(monitoring_router)

    return app
