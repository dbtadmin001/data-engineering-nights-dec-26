from __future__ import annotations

import threading
import uuid
import json
import logging
from collections import Counter, defaultdict, deque
from datetime import UTC, datetime, timedelta
from time import monotonic
from fastapi import Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse

from .cache import TtlCache
from .models import CollectionResponse, ErrorBody, HealthResponse, ObjectResponse, Pagination, ResponseMeta
from .repository import RepositoryError, TrinoRepository
from .settings import ApiSettings


ENRICHMENT_STATUSES = {
    "SUCCESS", "TIMEOUT", "RATE_LIMITED", "INVALID_REQUEST", "PROVIDER_ERROR",
    "NETWORK_ERROR", "RETRY_EXHAUSTED", "CIRCUIT_OPEN", "NOT_REQUIRED",
}
ALERT_CLASSES = {
    "LOW_ALTITUDE_HIGH_WIND", "LOW_ALTITUDE_FAR_FROM_AIRPORT",
    "WEATHER_ENRICHMENT_FAILURE", "NO_AIRPORT_MATCH", "STALE_OPERATIONAL_EVENT",
}
LOGGER = logging.getLogger("flight_query_api")


def create_app(settings: ApiSettings | None = None, repository: TrinoRepository | None = None) -> FastAPI:
    settings = settings or ApiSettings.from_environment()
    repository = repository or TrinoRepository(settings)
    cache = TtlCache()
    metrics: Counter[str] = Counter()
    rate_windows: dict[str, deque[float]] = defaultdict(deque)
    rate_lock = threading.Lock()
    app = FastAPI(
        title="Global Flight Interceptor Query API",
        version="1.0.0",
        description="Read-only governed Trino API. It performs no stream processing or external enrichment.",
    )
    app.state.settings, app.state.repository, app.state.cache, app.state.metrics = settings, repository, cache, metrics
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(settings.cors_origins),
        allow_credentials=False,
        allow_methods=["GET"],
        allow_headers=["Accept", "Content-Type", "X-Correlation-ID"],
    )

    @app.middleware("http")
    async def controls(request: Request, call_next):
        started = monotonic()
        correlation_id = request.headers.get("X-Correlation-ID") or str(uuid.uuid4())
        request.state.correlation_id = correlation_id
        try:
            length = int(request.headers.get("content-length", "0") or 0)
        except ValueError:
            return _error("INVALID_REQUEST", "content-length must be numeric", correlation_id, 400)
        if length > settings.maximum_request_bytes:
            return _error("REQUEST_TOO_LARGE", "request body exceeds configured limit", correlation_id, 413)
        client = request.client.host if request.client else "unknown"
        now = monotonic()
        with rate_lock:
            window = rate_windows[client]
            while window and window[0] < now - 60:
                window.popleft()
            if len(window) >= settings.rate_limit_per_minute:
                return _error("RATE_LIMITED", "request rate limit exceeded", correlation_id, 429)
            window.append(now)
        metrics["requests_total"] += 1
        try:
            response = await call_next(request)
        except Exception:
            metrics["responses_500"] += 1
            raise
        elapsed = (monotonic() - started) * 1000
        metrics[f"responses_{response.status_code}"] += 1
        metrics["endpoint_latency_ms_total"] += int(elapsed)
        response.headers["X-Correlation-ID"] = correlation_id
        LOGGER.info(json.dumps({
            "event": "api_request",
            "correlation_id": correlation_id,
            "method": request.method,
            "path": request.url.path,
            "status": response.status_code,
            "duration_ms": round(elapsed, 3),
        }, separators=(",", ":")))
        return response

    @app.exception_handler(RepositoryError)
    async def repository_error(request: Request, error: RepositoryError):
        status = 504 if error.code == "QUERY_TIMEOUT" else 503 if error.code == "TRINO_UNAVAILABLE" else 500
        return _error(error.code, str(error), request.state.correlation_id, status)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, _error_value: RequestValidationError):
        return _error("INVALID_FILTER", "request parameters are invalid", request.state.correlation_id, 422)

    @app.get("/api/v1/health", response_model=HealthResponse, tags=["health"])
    def health():
        return HealthResponse(status="alive")

    @app.get("/api/v1/ready", response_model=HealthResponse, tags=["health"])
    def ready():
        if not repository.ready():
            metrics["readiness_failures"] += 1
            return JSONResponse(status_code=503, content={"status": "not_ready", "service": "flight-query-api"})
        return HealthResponse(status="ready")

    @app.get("/api/v1/overview", response_model=ObjectResponse, tags=["analytics"])
    def overview():
        return _cached_object("overview", settings.aggregate_cache_ttl_seconds, repository.overview)

    @app.get("/api/v1/events/recent", response_model=CollectionResponse, tags=["events"])
    def recent_events(
        window=Depends(_window_dependency(settings)),
        limit: int = Query(100, ge=1, le=settings.maximum_page_size),
        offset: int = Query(0, ge=0, le=100_000),
        aircraft_id: str | None = Query(None, min_length=1, max_length=32, pattern=r"^[A-Za-z0-9:_-]+$"),
        airport_code: str | None = Query(None, min_length=1, max_length=12, pattern=r"^[A-Za-z0-9-]+$"),
        enrichment_status: str | None = None,
    ):
        if enrichment_status and enrichment_status not in ENRICHMENT_STATUSES:
            raise RequestValidationError([])
        rows = repository.recent_events(*window, limit, offset, aircraft_id, airport_code, enrichment_status)
        return _collection(rows, limit, offset)

    @app.get("/api/v1/events/map", response_model=CollectionResponse, tags=["events"])
    def map_events(
        window=Depends(_window_dependency(settings)),
        limit: int = Query(500, ge=1, le=settings.maximum_page_size),
        aircraft_id: str | None = Query(None, min_length=1, max_length=32, pattern=r"^[A-Za-z0-9:_-]+$"),
        airport_code: str | None = Query(None, min_length=1, max_length=12, pattern=r"^[A-Za-z0-9-]+$"),
        enrichment_status: str | None = None,
        source: str | None = None,
    ):
        if enrichment_status and enrichment_status not in ENRICHMENT_STATUSES:
            raise RequestValidationError([])
        if source and source not in {"opensky", "simulator"}:
            raise RequestValidationError([])
        rows = repository.map_events(*window, limit, aircraft_id, airport_code, enrichment_status, source)
        return _collection(rows, limit, 0)

    @app.get("/api/v1/coverage/regions", response_model=CollectionResponse, tags=["analytics"])
    def regional_coverage(window=Depends(_window_dependency(settings))):
        key = f"regional-coverage:{window}"
        return _cached_collection(
            key,
            settings.aggregate_cache_ttl_seconds,
            lambda: repository.regional_coverage(*window),
            8,
        )

    @app.get("/api/v1/alerts", response_model=CollectionResponse, tags=["alerts"])
    def alerts(
        window=Depends(_window_dependency(settings)),
        limit: int = Query(100, ge=1, le=settings.maximum_page_size),
        offset: int = Query(0, ge=0, le=100_000),
        alert_class: str | None = None,
    ):
        if alert_class and alert_class not in ALERT_CLASSES:
            raise RequestValidationError([])
        return _collection(repository.alerts(*window, limit, offset, alert_class), limit, offset)

    @app.get("/api/v1/metrics/enrichment", response_model=CollectionResponse, tags=["metrics"])
    def enrichment_metrics(window=Depends(_window_dependency(settings)), limit: int = Query(168, ge=1, le=744)):
        key = f"enrichment:{window}:{limit}"
        return _cached_collection(
            key, settings.aggregate_cache_ttl_seconds,
            lambda: repository.windowed_view("enrichment_performance", "event_hour", *window, limit),
            limit,
        )

    @app.get("/api/v1/metrics/data-quality", response_model=ObjectResponse, tags=["metrics"])
    def data_quality():
        return _cached_object("data-quality", settings.aggregate_cache_ttl_seconds, repository.data_quality)

    @app.get("/api/v1/airports/summary", response_model=CollectionResponse, tags=["airports"])
    def airport_summary(window=Depends(_window_dependency(settings)), limit: int = Query(500, ge=1, le=1000)):
        key = f"airports:{window}:{limit}"
        return _cached_collection(
            key, settings.aggregate_cache_ttl_seconds,
            lambda: repository.windowed_view("historical_airport_analysis", "event_date", *window, limit),
            limit,
        )

    @app.get("/api/v1/events/{event_id}/trace", response_model=CollectionResponse, tags=["events"])
    def event_trace(event_id: str, request: Request):
        if not 1 <= len(event_id) <= 128 or not all(char.isalnum() or char in ":_-" for char in event_id):
            raise RequestValidationError([])
        key = f"trace:{event_id}"
        rows = cache.get(key)
        cache_status = "HIT"
        if rows is None:
            rows, cache_status = repository.trace(event_id), "MISS"
            cache.put(key, rows, settings.event_cache_ttl_seconds)
        if not rows:
            return _error("EVENT_NOT_FOUND", "event ID was not found", request.state.correlation_id, 404)
        return _collection(rows, 100, 0, cache_status)

    @app.get("/api/v1/filters", response_model=ObjectResponse, tags=["metadata"])
    def filters():
        return ObjectResponse(
            data={
                "enrichment_statuses": sorted(ENRICHMENT_STATUSES),
                "alert_classes": sorted(ALERT_CLASSES),
                "maximum_page_size": settings.maximum_page_size,
                "maximum_range_days": settings.maximum_range_days,
                "units": {"altitude": "feet", "distance": "km", "wind_speed": "m/s", "latency": "ms"},
            },
            meta=ResponseMeta(cache_status="STATIC"),
        )

    @app.get("/api/v1/metrics/service", response_model=ObjectResponse, tags=["metrics"])
    def service_metrics():
        return ObjectResponse(
            data={
                **metrics,
                "trino_queries": repository.query_count,
                "trino_query_latency_ms_total": round(repository.total_query_ms, 3),
                "trino_timeouts": repository.timeout_count,
                "trino_result_rows": repository.total_rows,
                "active_connections": repository.active_connections,
            },
            meta=ResponseMeta(cache_status="LIVE"),
        )

    @app.get("/metrics", include_in_schema=False)
    def prometheus_metrics():
        values = {
            "flight_api_requests_total": metrics["requests_total"],
            "flight_api_request_duration_milliseconds_sum": metrics["endpoint_latency_ms_total"],
            "flight_api_cache_hits_total": metrics["cache_hit"],
            "flight_api_cache_misses_total": metrics["cache_miss"],
            "flight_api_readiness_failures_total": metrics["readiness_failures"],
            "flight_api_trino_queries_total": repository.query_count,
            "flight_api_trino_query_duration_milliseconds_sum": repository.total_query_ms,
            "flight_api_trino_timeouts_total": repository.timeout_count,
            "flight_api_trino_result_rows_total": repository.total_rows,
            "flight_api_trino_active_connections": repository.active_connections,
        }
        values.update({
            f'flight_api_responses_total{{status="{key.removeprefix("responses_")}"}}': value
            for key, value in metrics.items() if key.startswith("responses_")
        })
        lines = ["# Global Flight Interceptor FastAPI metrics"]
        lines.extend(f"{name} {value}" for name, value in sorted(values.items()))
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")

    def _cached_object(key: str, ttl: float, loader):
        value = cache.get(key)
        status = "HIT"
        if value is None:
            value, status = loader(), "MISS"
            cache.put(key, value, ttl)
        metrics[f"cache_{status.lower()}"] += 1
        row = value[0] if isinstance(value, list) and value else value
        return ObjectResponse(data=row or {}, meta=ResponseMeta(data_through=(row or {}).get("data_through"), cache_status=status))

    def _cached_collection(key: str, ttl: float, loader, limit: int):
        value = cache.get(key)
        status = "HIT"
        if value is None:
            value, status = loader(), "MISS"
            cache.put(key, value, ttl)
        metrics[f"cache_{status.lower()}"] += 1
        return _collection(value, limit, 0, status)

    return app


def _window_dependency(settings: ApiSettings):
    def window(
        start: datetime | None = None,
        end: datetime | None = None,
    ) -> tuple[datetime, datetime]:
        end = end or datetime.now(UTC)
        start = start or end - timedelta(hours=1)
        if start.tzinfo is None or end.tzinfo is None or start >= end:
            raise RequestValidationError([])
        if end - start > timedelta(days=settings.maximum_range_days):
            raise RequestValidationError([])
        return start.astimezone(UTC), end.astimezone(UTC)
    return window


def _collection(rows, limit: int, offset: int, cache_status: str = "MISS"):
    return CollectionResponse(
        data=rows,
        meta=ResponseMeta(cache_status=cache_status),
        pagination=Pagination(limit=limit, offset=offset, returned=len(rows)),
    )


def _error(code: str, message: str, correlation_id: str, status: int):
    return JSONResponse(
        status_code=status,
        content=ErrorBody(code=code, message=message, correlation_id=correlation_id).model_dump(),
    )


app = create_app()
