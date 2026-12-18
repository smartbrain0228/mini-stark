"""
api/exceptions.py

Gestion centralisée des exceptions HTTP et métier pour l'API FastAPI (Lot E6.3).
- Garantit une enveloppe JSON uniforme `ApiErrorResponseSchema`.
- Mappe chaque erreur vers les codes HTTP 401, 403, 404, 422, 429, 503 et 500.
- Expurge systématiquement tout secret éventuel via `sanitize_sensitive_text` / `sanitize_payload`.
"""

from __future__ import annotations

from datetime import datetime, timezone
import logging
from typing import Any, Mapping

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

from api.schemas.common import ApiErrorDetailSchema, ApiErrorResponseSchema
from api.security import (
    ApiSecuritySettings,
    AuthNotConfiguredError,
    ExpiredTokenError,
    ForbiddenUrlCredentialError,
    InvalidCredentialsError,
    RateLimitExceededError,
    SecurityError,
    sanitize_payload,
    sanitize_sensitive_text,
)
from api.services import ApiReadTimeoutError, TradeNotFoundError

logger = logging.getLogger(__name__)


def _resolve_security(request: Request) -> ApiSecuritySettings | None:
    container = getattr(request.app.state, "container", None)
    if container is not None and hasattr(container, "security"):
        return container.security
    return None


def _request_id(request: Request) -> str | None:
    return getattr(request.state, "request_id", None) or request.headers.get("X-Request-ID")


def build_error_json_response(
    request: Request,
    *,
    status_code: int,
    code: str,
    message: str,
    details: Mapping[str, Any] | None = None,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    security = _resolve_security(request)
    safe_message = sanitize_sensitive_text(message, security) or "Erreur API."
    safe_details = (
        sanitize_payload(dict(details), security) if details is not None else None
    )
    req_id = _request_id(request)

    envelope = ApiErrorResponseSchema(
        status="error",
        error=ApiErrorDetailSchema(
            code=code,
            message=safe_message,
            details=safe_details,
        ),
        timestamp=datetime.now(timezone.utc),
        request_id=req_id,
    )
    resp_headers: dict[str, str] = {"Cache-Control": "no-store"}
    if req_id:
        resp_headers["X-Request-ID"] = req_id
    if headers:
        resp_headers.update(headers)

    return JSONResponse(
        status_code=int(status_code),
        content=envelope.model_dump(mode="json"),
        headers=resp_headers,
    )


def register_exception_handlers(app: FastAPI) -> None:
    """Enregistre tous les gestionnaires d'exceptions normalisés sur l'instance FastAPI."""

    @app.exception_handler(RateLimitExceededError)
    async def _handle_rate_limit(
        request: Request,
        exc: RateLimitExceededError,
    ) -> JSONResponse:
        return build_error_json_response(
            request,
            status_code=429,
            code=exc.code,
            message=exc.message,
            details={
                "retry_after_sec": exc.retry_after_sec,
                "limit": exc.limit,
                "window_sec": exc.window_sec,
            },
            headers={"Retry-After": str(exc.retry_after_sec)},
        )

    @app.exception_handler(AuthNotConfiguredError)
    async def _handle_auth_not_configured(
        request: Request,
        exc: AuthNotConfiguredError,
    ) -> JSONResponse:
        return build_error_json_response(
            request,
            status_code=503,
            code=exc.code,
            message=exc.message,
        )

    @app.exception_handler(ForbiddenUrlCredentialError)
    async def _handle_forbidden_url_credentials(
        request: Request,
        exc: ForbiddenUrlCredentialError,
    ) -> JSONResponse:
        return build_error_json_response(
            request,
            status_code=403,
            code=exc.code,
            message=exc.message,
            details={"rejected_param": exc.param_name},
        )

    @app.exception_handler(ExpiredTokenError)
    async def _handle_expired_token(
        request: Request,
        exc: ExpiredTokenError,
    ) -> JSONResponse:
        return build_error_json_response(
            request,
            status_code=401,
            code=exc.code,
            message=exc.message,
            headers={"WWW-Authenticate": "Bearer"},
        )

    @app.exception_handler(InvalidCredentialsError)
    async def _handle_invalid_credentials(
        request: Request,
        exc: InvalidCredentialsError,
    ) -> JSONResponse:
        return build_error_json_response(
            request,
            status_code=401,
            code=exc.code,
            message=exc.message,
            headers={"WWW-Authenticate": "Bearer"},
        )

    @app.exception_handler(SecurityError)
    async def _handle_generic_security_error(
        request: Request,
        exc: SecurityError,
    ) -> JSONResponse:
        headers = {"WWW-Authenticate": "Bearer"} if exc.status_code == 401 else None
        return build_error_json_response(
            request,
            status_code=exc.status_code,
            code=exc.code,
            message=exc.message,
            headers=headers,
        )

    @app.exception_handler(TradeNotFoundError)
    async def _handle_trade_not_found(
        request: Request,
        exc: TradeNotFoundError,
    ) -> JSONResponse:
        return build_error_json_response(
            request,
            status_code=404,
            code="TRADE_NOT_FOUND",
            message=str(exc),
            details={
                "trading_mode": exc.trading_mode,
                "source_trade_id": exc.source_trade_id,
            },
        )

    @app.exception_handler(ApiReadTimeoutError)
    async def _handle_read_timeout(
        request: Request,
        exc: ApiReadTimeoutError,
    ) -> JSONResponse:
        return build_error_json_response(
            request,
            status_code=503,
            code="READ_TIMEOUT",
            message=str(exc),
            details={
                "operation": exc.operation,
                "timeout_sec": exc.timeout_sec,
                "reason": exc.reason,
            },
        )

    @app.exception_handler(RequestValidationError)
    async def _handle_request_validation_error(
        request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        clean_errors = []
        for err in exc.errors():
            clean_errors.append(
                {
                    "loc": [str(x) for x in err.get("loc", ())],
                    "msg": str(err.get("msg", "")),
                    "type": str(err.get("type", "")),
                }
            )
        return build_error_json_response(
            request,
            status_code=422,
            code="VALIDATION_ERROR",
            message="Paramètres de requête invalides.",
            details={"errors": clean_errors},
        )

    @app.exception_handler(ValidationError)
    async def _handle_pydantic_validation_error(
        request: Request,
        exc: ValidationError,
    ) -> JSONResponse:
        clean_errors = []
        for err in exc.errors():
            clean_errors.append(
                {
                    "loc": [str(x) for x in err.get("loc", ())],
                    "msg": str(err.get("msg", "")),
                    "type": str(err.get("type", "")),
                }
            )
        return build_error_json_response(
            request,
            status_code=422,
            code="VALIDATION_ERROR",
            message="Validation des paramètres échouée.",
            details={"errors": clean_errors},
        )

    @app.exception_handler(ValueError)
    async def _handle_value_error(
        request: Request,
        exc: ValueError,
    ) -> JSONResponse:
        return build_error_json_response(
            request,
            status_code=422,
            code="VALIDATION_ERROR",
            message=str(exc),
        )

    @app.exception_handler(StarletteHTTPException)
    async def _handle_starlette_http_exception(
        request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        code_map = {
            401: "UNAUTHORIZED",
            403: "FORBIDDEN",
            404: "NOT_FOUND",
            405: "METHOD_NOT_ALLOWED",
            422: "VALIDATION_ERROR",
            429: "RATE_LIMIT_EXCEEDED",
            503: "SERVICE_UNAVAILABLE",
        }
        return build_error_json_response(
            request,
            status_code=exc.status_code,
            code=code_map.get(exc.status_code, "HTTP_ERROR"),
            message=str(exc.detail or "Erreur HTTP."),
        )

    @app.exception_handler(Exception)
    async def _handle_unhandled_exception(
        request: Request,
        exc: Exception,
    ) -> JSONResponse:
        security = _resolve_security(request)
        safe_err = sanitize_sensitive_text(str(exc), security)
        logger.error("Erreur interne non gérée sur %s : %s", request.url.path, safe_err)
        return build_error_json_response(
            request,
            status_code=500,
            code="INTERNAL_ERROR",
            message=f"Erreur interne du serveur : {safe_err}",
        )
