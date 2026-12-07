from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class ResponseMeta(BaseModel):
    generated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    data_through: datetime | None = None
    cache_status: str = "MISS"


class Pagination(BaseModel):
    limit: int
    offset: int
    returned: int


class CollectionResponse(BaseModel):
    model_config = ConfigDict(json_schema_extra={"examples": [{"data": [], "meta": {"cache_status": "MISS"}, "pagination": {"limit": 100, "offset": 0, "returned": 0}}]})
    data: list[dict[str, Any]]
    meta: ResponseMeta
    pagination: Pagination | None = None


class ObjectResponse(BaseModel):
    data: dict[str, Any] | list[dict[str, Any]]
    meta: ResponseMeta


class HealthResponse(BaseModel):
    status: str
    service: str = "flight-query-api"
    generated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class ErrorBody(BaseModel):
    code: str
    message: str
    correlation_id: str
