"""
api/dependencies.py

Dépendances FastAPI partagées par les routers (Lot E6.3) :
- Injection du conteneur read-only `ApiRuntimeContainer`.
- Rejet systématique des identifiants dans les paramètres d'URL (`403 Forbidden`).
- Application des limiteurs de débit (`SlidingWindowRateLimiter`, `429 Too Many Requests`).
- Vérification obligatoire du Bearer token HMAC-SHA256 sur toutes les routes privées (`401` / `403` / `503`).
- Construction et validation Pydantic des filtres de journal (`JournalFilterSchema`, `422`).
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Optional

from fastapi import Depends, Query, Request

from core.journal_query_service import DEFAULT_PAGE_SIZE

from api.container import ApiRuntimeContainer
from api.schemas.journal import JournalFilterSchema
from api.security import (
    AuthNotConfiguredError,
    InvalidCredentialsError,
    SecurityError,
    VerifiedSession,
    reject_credentials_in_query_params,
    verify_bearer_token,
)


def get_container(request: Request) -> ApiRuntimeContainer:
    container = getattr(request.app.state, "container", None)
    if not isinstance(container, ApiRuntimeContainer):
        raise RuntimeError("ApiRuntimeContainer non initialisé sur app.state.container.")
    return container


def get_client_ip(request: Request) -> str:
    if request.client and request.client.host:
        return str(request.client.host)
    return "127.0.0.1"


def enforce_public_request_security(
    request: Request,
    container: ApiRuntimeContainer = Depends(get_container),
) -> None:
    """
    Sécurité appliquée à la route publique `/api/v1/health` :
    - Rejet de tout secret ou token dans la query string (403).
    - Limitation de débit globale (429).
    """
    reject_credentials_in_query_params(request.query_params)
    container.api_rate_limiter.enforce(get_client_ip(request))


def enforce_login_request_security(
    request: Request,
    container: ApiRuntimeContainer = Depends(get_container),
) -> None:
    """
    Sécurité appliquée à `POST /api/v1/auth/login` :
    - Rejet de tout secret ou token dans la query string (403).
    - Limitation de débit stricte anti-bruteforce (429).
    - Vérification que l'authentification opérateur est configurée (503).
    """
    reject_credentials_in_query_params(request.query_params)
    container.auth_rate_limiter.enforce(f"auth:{get_client_ip(request)}")
    if not container.security.is_configured:
        raise AuthNotConfiguredError()


def require_bearer_session(
    request: Request,
    container: ApiRuntimeContainer = Depends(get_container),
) -> VerifiedSession:
    """
    Exige un Bearer token HMAC-SHA256 valide et non expiré sur toutes les routes privées.
    - Rejette les identifiants passés dans l'URL (403).
    - Applique le rate limit API (429).
    - Refuse en fail-closed si `FASTAPI_OPERATOR_API_KEY` n'est pas configurée (503).
    - Rejette l'utilisation directe d'un header `X-API-Key` sur les routes privées (403).
    - Vérifie la signature et l'expiration du Bearer token (401).
    """
    reject_credentials_in_query_params(request.query_params)
    container.api_rate_limiter.enforce(get_client_ip(request))

    if not container.security.is_configured:
        raise AuthNotConfiguredError()

    auth_header = request.headers.get("Authorization")
    if not auth_header or not auth_header.strip():
        if request.headers.get("X-API-Key"):
            raise SecurityError(
                code="BEARER_TOKEN_REQUIRED",
                message=(
                    "Un jeton Bearer est obligatoire pour accéder aux routes privées. "
                    "Authentifiez-vous via POST /api/v1/auth/login."
                ),
                status_code=403,
            )
        raise InvalidCredentialsError("Jeton d'authentification Bearer manquant.")

    raw_auth = auth_header.strip()
    if not raw_auth.lower().startswith("bearer "):
        raise InvalidCredentialsError("Schéma Authorization non supporté (attendu: Bearer).")

    token = raw_auth[7:].strip()
    return verify_bearer_token(token, container.security)


def parse_journal_filter(
    trading_mode: Optional[str] = Query(default=None),
    environment: Optional[str] = Query(default=None),
    trading_modes: Optional[str] = Query(default=None),
    slot_id: Optional[str] = Query(default=None),
    symbol: Optional[str] = Query(default=None),
    strategy: Optional[str] = Query(default=None),
    side: Optional[str] = Query(default=None),
    result: Optional[str] = Query(default=None),
    exit_reason: Optional[str] = Query(default=None),
    pnl_source: Optional[str] = Query(default=None),
    exchange: Optional[str] = Query(default=None),
    market_type: Optional[str] = Query(default=None),
    date_from: Optional[datetime] = Query(default=None),
    date_to: Optional[datetime] = Query(default=None),
    min_net_pnl: Optional[Decimal] = Query(default=None),
    max_net_pnl: Optional[Decimal] = Query(default=None),
    sort_by: str = Query(default="closed_at"),
    sort_direction: str = Query(default="desc"),
    page: int = Query(default=1),
    page_size: int = Query(default=DEFAULT_PAGE_SIZE),
    cursor: Optional[str] = Query(default=None),
    cursor_closed_at: Optional[datetime] = Query(default=None),
    cursor_source_trade_id: Optional[str] = Query(default=None),
    synced_up_to: Optional[datetime] = Query(default=None),
) -> JournalFilterSchema:
    effective_mode = trading_mode if trading_mode is not None else environment
    return JournalFilterSchema(
        trading_mode=effective_mode,
        trading_modes=trading_modes,  # type: ignore[arg-type]
        slot_id=slot_id,
        symbol=symbol,
        strategy=strategy,
        side=side,
        result=result,
        exit_reason=exit_reason,
        pnl_source=pnl_source,
        exchange=exchange,
        market_type=market_type,
        date_from=date_from,
        date_to=date_to,
        min_net_pnl=min_net_pnl,
        max_net_pnl=max_net_pnl,
        sort_by=sort_by,
        sort_direction=sort_direction,
        page=page,
        page_size=page_size,
        cursor=cursor,
        cursor_closed_at=cursor_closed_at,
        cursor_source_trade_id=cursor_source_trade_id,
        synced_up_to=synced_up_to,
    )
