"""
api/schemas/auth.py

Schémas Pydantic v2 pour l'authentification opérateur unique (Lot E6.2).
"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import Field

from .common import OptionalUtcDatetime, StarkApiBaseSchema, UtcDatetime


class LoginRequestSchema(StarkApiBaseSchema):
    api_key: str = Field(..., min_length=1, max_length=512)


class TokenResponseSchema(StarkApiBaseSchema):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    expires_in: int
    expires_at: UtcDatetime
    issued_at: UtcDatetime
    token_id: str


class SessionStatusSchema(StarkApiBaseSchema):
    authenticated: bool
    operator: str
    auth_method: Literal["api_key", "bearer_token"]
    issued_at: OptionalUtcDatetime = None
    expires_at: OptionalUtcDatetime = None
    token_id: Optional[str] = None
