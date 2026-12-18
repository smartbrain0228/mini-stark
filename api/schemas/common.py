"""
api/schemas/common.py

Schémas Pydantic v2 communs, sérialisation Decimal en chaînes exactes,
conservation stricte de None -> null et normalisation des dates en UTC (Lot E6.2).
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Annotated, Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, PlainSerializer, field_validator


def _serialize_decimal_str(val: Decimal | None) -> str | None:
    if val is None:
        return None
    if isinstance(val, Decimal):
        return format(val, "f")
    return format(Decimal(str(val)), "f")


def _ensure_utc_datetime(val: datetime | str | None) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, str):
        raw = val.strip()
        if not raw:
            return None
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    if isinstance(val, datetime):
        if val.tzinfo is None:
            return val.replace(tzinfo=timezone.utc)
        return val.astimezone(timezone.utc)
    raise TypeError(f"Type datetime non supporté : {type(val)!r}")


def _serialize_utc_datetime(val: datetime | None) -> str | None:
    if val is None:
        return None
    dt = _ensure_utc_datetime(val)
    assert dt is not None
    return dt.isoformat()


DecimalStr = Annotated[
    Decimal,
    PlainSerializer(_serialize_decimal_str, return_type=str, when_used="json"),
]

OptionalDecimalStr = Annotated[
    Optional[Decimal],
    PlainSerializer(_serialize_decimal_str, return_type=Optional[str], when_used="json"),
]

UtcDatetime = Annotated[
    datetime,
    PlainSerializer(_serialize_utc_datetime, return_type=str, when_used="json"),
]

OptionalUtcDatetime = Annotated[
    Optional[datetime],
    PlainSerializer(_serialize_utc_datetime, return_type=Optional[str], when_used="json"),
]


class StarkApiBaseSchema(BaseModel):
    """
    Base commune de tous les schémas Pydantic v2 de Stark (Lot E6.2).
    - Immuable (`frozen=True`).
    - Compatible avec les DTO `@dataclass(frozen=True)` (`from_attributes=True`).
    - Convertit automatiquement toutes les instances `datetime` naïves ou localisées en UTC.
    """

    model_config = ConfigDict(
        frozen=True,
        from_attributes=True,
        populate_by_name=True,
        extra="forbid",
    )

    @field_validator("*", mode="before")
    @classmethod
    def _normalize_datetimes_to_utc(cls, v: Any) -> Any:
        if isinstance(v, datetime):
            return _ensure_utc_datetime(v)
        return v


class ApiErrorDetailSchema(StarkApiBaseSchema):
    code: str
    message: str
    details: Optional[dict[str, Any]] = None


class ApiErrorResponseSchema(StarkApiBaseSchema):
    status: Literal["error"] = "error"
    error: ApiErrorDetailSchema
    timestamp: UtcDatetime
    request_id: Optional[str] = None


class HealthResponseSchema(StarkApiBaseSchema):
    status: Literal["ok", "degraded"]
    app_name: str
    environment: str
    market_data_provider: str
    uptime_sec: float
    timestamp: UtcDatetime
