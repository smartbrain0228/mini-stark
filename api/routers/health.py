"""
api/routers/health.py

Endpoint public de vérification d'état (`GET /api/v1/health`) — Lot E6.3.
Ne révèle aucun secret ni aucun détail sensible interne.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends

from api.container import ApiRuntimeContainer
from api.dependencies import enforce_public_request_security, get_container
from api.schemas.common import HealthResponseSchema

router = APIRouter(prefix="/api/v1", tags=["health"])


@router.get(
    "/health",
    response_model=HealthResponseSchema,
    dependencies=[Depends(enforce_public_request_security)],
)
async def get_health(
    container: ApiRuntimeContainer = Depends(get_container),
) -> HealthResponseSchema:
    return await container.monitoring.get_health()
