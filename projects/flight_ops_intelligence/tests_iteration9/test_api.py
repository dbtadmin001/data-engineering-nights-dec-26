from __future__ import annotations

from datetime import UTC, datetime

from fastapi.testclient import TestClient

from projects.flight_ops_intelligence.api.app import create_app
from projects.flight_ops_intelligence.api.repository import RepositoryUnavailable
from projects.flight_ops_intelligence.api.settings import ApiSettings


def settings(**changes):
    values = {
        "environment": "test", "host": "127.0.0.1", "port": 8000,
        "trino_host": "trino", "trino_port": 8080, "trino_user": "flight_api",
        "trino_catalog": "flight_lakehouse", "trino_schema": "aviation_analytics",
        "trino_http_scheme": "http", "query_timeout_seconds": 1,
        "maximum_connections": 2, "maximum_page_size": 10, "maximum_range_days": 7,
        "cors_origins": ("http://dashboard.test",), "aggregate_cache_ttl_seconds": 30,
        "event_cache_ttl_seconds": 1, "maximum_request_bytes": 1024,
        "rate_limit_per_minute": 1000,
    }
    values.update(changes)
    return ApiSettings(**values)


class FakeRepository:
    query_count = timeout_count = total_rows = active_connections = 0
    total_query_ms = 0.0
    overview_calls = 0
    fail_ready = False

    def ready(self):
        if self.fail_ready:
            raise RepositoryUnavailable("unavailable")
        return True

    def overview(self):
        self.overview_calls += 1
        return [{"event_count": 2, "data_through": datetime(2026, 7, 30, tzinfo=UTC)}]

    def recent_events(self, start, end, limit, offset, aircraft_id, airport_code, enrichment_status):
        return [{"event_id": "evt-1", "event_time": start, "wind_speed_unit": "m/s"}]

    def map_events(self, start, end, limit, aircraft_id, airport_code, enrichment_status, source):
        return [{"event_id": "evt-map", "event_time": start, "latitude": 0, "longitude": 32}]

    def regional_coverage(self, start, end):
        return [{"region": "SUB_SAHARAN_AFRICA", "aircraft_count": 2, "observation_status": "LIMITED_OBSERVATIONS"}]

    def alerts(self, start, end, limit, offset, alert_class):
        return [{"event_id": "evt-1", "alert_class": alert_class or "NO_AIRPORT_MATCH"}]

    def windowed_view(self, view, column, start, end, limit):
        return [{"view": view, column: start}]

    def data_quality(self):
        return [{"valid_enriched_records": 2, "late_records_unavailable": None}]

    def trace(self, event_id):
        return [] if event_id == "missing" else [{"event_id": event_id, "evidence_type": "ENRICHED"}]


def client(repository=None, **setting_changes):
    return TestClient(create_app(settings(**setting_changes), repository or FakeRepository()))


def test_health_and_readiness_are_distinct():
    repository = FakeRepository()
    api = client(repository)
    assert api.get("/api/v1/health").json()["status"] == "alive"
    assert api.get("/api/v1/ready").json()["status"] == "ready"
    repository.fail_ready = True
    response = api.get("/api/v1/ready")
    assert response.status_code == 503
    assert response.json()["code"] == "TRINO_UNAVAILABLE"


def test_overview_cache_and_metadata():
    repository = FakeRepository()
    api = client(repository)
    first = api.get("/api/v1/overview").json()
    second = api.get("/api/v1/overview").json()
    assert first["meta"]["cache_status"] == "MISS"
    assert second["meta"]["cache_status"] == "HIT"
    assert repository.overview_calls == 1
    assert first["meta"]["data_through"].endswith("Z")


def test_filters_limits_windows_and_injection_are_rejected():
    api = client()
    assert api.get("/api/v1/events/recent?limit=11").status_code == 422
    assert api.get("/api/v1/events/recent?aircraft_id=x%27%20OR%201%3D1").status_code == 422
    assert api.get("/api/v1/events/recent?enrichment_status=UNKNOWN").status_code == 422
    response = api.get(
        "/api/v1/events/recent?start=2026-01-01T00:00:00Z&end=2026-02-01T00:00:00Z"
    )
    assert response.status_code == 422
    assert response.json()["code"] == "INVALID_FILTER"


def test_collections_trace_not_found_and_pagination():
    api = client()
    recent = api.get("/api/v1/events/recent?limit=5&offset=2").json()
    assert recent["pagination"] == {"limit": 5, "offset": 2, "returned": 1}
    assert api.get("/api/v1/events/evt-1/trace").json()["data"][0]["evidence_type"] == "ENRICHED"
    missing = api.get("/api/v1/events/missing/trace")
    assert missing.status_code == 404
    assert missing.json()["code"] == "EVENT_NOT_FOUND"
    assert missing.json()["correlation_id"]


def test_map_is_spatially_sampled_and_coverage_is_explicit():
    api = client()
    assert api.get("/api/v1/events/map?limit=5&source=opensky").json()["data"][0]["event_id"] == "evt-map"
    assert api.get("/api/v1/events/map?source=untrusted").status_code == 422
    coverage = api.get("/api/v1/coverage/regions").json()["data"][0]
    assert coverage == {
        "region": "SUB_SAHARAN_AFRICA",
        "aircraft_count": 2,
        "observation_status": "LIMITED_OBSERVATIONS",
    }


def test_cors_openapi_and_filter_metadata():
    api = client()
    response = api.options(
        "/api/v1/overview",
        headers={"Origin": "http://dashboard.test", "Access-Control-Request-Method": "GET"},
    )
    assert response.headers["access-control-allow-origin"] == "http://dashboard.test"
    assert "http://evil.test" not in api.options(
        "/api/v1/overview",
        headers={"Origin": "http://evil.test", "Access-Control-Request-Method": "GET"},
    ).headers.get("access-control-allow-origin", "")
    schema = api.get("/openapi.json").json()
    assert "/api/v1/events/{event_id}/trace" in schema["paths"]
    assert api.get("/api/v1/filters").json()["data"]["units"]["distance"] == "km"


def test_request_size_and_correlation_id():
    api = client()
    response = api.get(
        "/api/v1/health",
        headers={"Content-Length": "2048", "X-Correlation-ID": "corr-123"},
    )
    assert response.status_code == 413
    assert response.json()["correlation_id"] == "corr-123"


def test_prometheus_metrics_are_scrapeable_without_event_payloads():
    api = client()
    api.get("/api/v1/health")
    response = api.get("/metrics")
    assert response.status_code == 200
    assert "flight_api_requests_total" in response.text
    assert "flight_api_trino_queries_total" in response.text
    assert "event_id" not in response.text
