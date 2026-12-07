from __future__ import annotations

import os
from dataclasses import dataclass

from projects.flight_ops_intelligence.modules.settings import ConfigurationError


@dataclass(frozen=True)
class ApiSettings:
    environment: str
    host: str
    port: int
    trino_host: str
    trino_port: int
    trino_user: str
    trino_catalog: str
    trino_schema: str
    trino_http_scheme: str
    query_timeout_seconds: float
    maximum_connections: int
    maximum_page_size: int
    maximum_range_days: int
    cors_origins: tuple[str, ...]
    aggregate_cache_ttl_seconds: float
    event_cache_ttl_seconds: float
    maximum_request_bytes: int
    rate_limit_per_minute: int

    def __post_init__(self) -> None:
        if self.environment not in {"dev", "test", "prod"}:
            raise ConfigurationError("FLIGHT_ENVIRONMENT must be dev, test, or prod")
        if min(
            self.port, self.trino_port, self.maximum_connections, self.maximum_page_size,
            self.maximum_range_days, self.maximum_request_bytes, self.rate_limit_per_minute,
        ) <= 0:
            raise ConfigurationError("API limits and ports must be positive")
        if self.query_timeout_seconds <= 0 or min(
            self.aggregate_cache_ttl_seconds, self.event_cache_ttl_seconds
        ) < 0:
            raise ConfigurationError("API timeout must be positive and cache TTLs non-negative")
        if self.environment == "prod" and ("*" in self.cors_origins or not self.cors_origins):
            raise ConfigurationError("production CORS origins must be explicit")
        if not all((self.host, self.trino_host, self.trino_user, self.trino_catalog, self.trino_schema)):
            raise ConfigurationError("API and Trino connection settings cannot be empty")

    @classmethod
    def from_environment(cls) -> ApiSettings:
        def integer(name: str, default: str) -> int:
            try:
                return int(os.getenv(name, default))
            except ValueError as error:
                raise ConfigurationError(f"{name} must be an integer") from error

        def number(name: str, default: str) -> float:
            try:
                return float(os.getenv(name, default))
            except ValueError as error:
                raise ConfigurationError(f"{name} must be numeric") from error

        origins = tuple(item.strip() for item in os.getenv("FLIGHT_API_CORS_ORIGINS", "http://localhost:5173").split(",") if item.strip())
        return cls(
            environment=os.getenv("FLIGHT_ENVIRONMENT", "dev"),
            host=os.getenv("FLIGHT_API_HOST", "127.0.0.1"),
            port=integer("FLIGHT_API_PORT", "8000"),
            trino_host=os.getenv("TRINO_HOST", "localhost"),
            trino_port=integer("TRINO_PORT", "18080"),
            trino_user=os.getenv("TRINO_API_USER", "flight_api"),
            trino_catalog=os.getenv("TRINO_CATALOG", "flight_lakehouse"),
            trino_schema=os.getenv("TRINO_ANALYTICS_SCHEMA", "aviation_analytics"),
            trino_http_scheme=os.getenv("TRINO_HTTP_SCHEME", "http"),
            query_timeout_seconds=number("TRINO_QUERY_TIMEOUT_SECONDS", "30"),
            maximum_connections=integer("TRINO_MAX_CONNECTIONS", "8"),
            maximum_page_size=integer("FLIGHT_API_MAX_PAGE_SIZE", "500"),
            maximum_range_days=integer("FLIGHT_API_MAX_RANGE_DAYS", "90"),
            cors_origins=origins,
            aggregate_cache_ttl_seconds=number("FLIGHT_API_AGGREGATE_CACHE_TTL_SECONDS", "30"),
            event_cache_ttl_seconds=number("FLIGHT_API_EVENT_CACHE_TTL_SECONDS", "5"),
            maximum_request_bytes=integer("FLIGHT_API_MAX_REQUEST_BYTES", "16384"),
            rate_limit_per_minute=integer("FLIGHT_API_RATE_LIMIT_PER_MINUTE", "120"),
        )
