"""
api/routers/auth.py

Routes d'authentification opérateur unique (Lot E6.3) :
- `POST /api/v1/auth/login` : échange la clé API opérateur contre un Bearer token signé HMAC-SHA256.
- `GET /api/v1/auth/session` : vérifie la validité de la session Bearer courante.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends

from api.container import ApiRuntimeContainer
from api.dependencies import (
    enforce_login_request_security,
    get_container,
    require_bearer_session,
)
from api.schemas.auth import LoginRequestSchema, SessionStatusSchema, TokenResponseSchema
from api.security import VerifiedSession, issue_bearer_token, verify_operator_api_key

router = APIRouter(prefix="/api/v1/auth", tags=["auth"])


@router.post(
    "/login",
    response_model=TokenResponseSchema,
    dependencies=[Depends(enforce_login_request_security)],
)
async def login_operator(
    payload: LoginRequestSchema,
    container: ApiRuntimeContainer = Depends(get_container),
) -> TokenResponseSchema:
    verify_operator_api_key(payload.api_key, container.security)
    issued = issue_bearer_token(container.security)
    return TokenResponseSchema(
        access_token=issued.access_token,
        token_type="bearer",
        expires_in=issued.expires_in,
        expires_at=issued.expires_at,
        issued_at=issued.issued_at,
        token_id=issued.token_id,
    )


@router.get(
    "/session",
    response_model=SessionStatusSchema,
)
async def get_session_status(
    session: VerifiedSession = Depends(require_bearer_session),
) -> SessionStatusSchema:
    return SessionStatusSchema(
        authenticated=True,
        operator=session.operator,
        auth_method="bearer_token",
        issued_at=session.issued_at,
        expires_at=session.expires_at,
        token_id=session.token_id,
    )
