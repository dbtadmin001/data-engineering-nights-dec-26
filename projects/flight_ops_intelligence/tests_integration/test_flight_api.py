"""Opt-in smoke tests against the composed API and its real Trino dependency."""

from __future__ import annotations

import os

import httpx
import pytest


pytestmark = pytest.mark.skipif(
    os.getenv("RUN_FLIGHT_API_INTEGRATION") != "1",
    reason="set RUN_FLIGHT_API_INTEGRATION=1 after starting the on-prem stack",
)
BASE_URL = os.getenv("FLIGHT_API_URL", "http://localhost:18000").rstrip("/")


@pytest.fixture(scope="module")
def client():
    with httpx.Client(base_url=BASE_URL, timeout=15) as value:
        yield value


def test_health_and_readiness(client):
    health = client.get("/api/v1/health")
    assert health.status_code == 200
    assert health.json()["status"] == "alive"

    ready = client.get("/api/v1/ready")
    assert ready.status_code == 200
    assert ready.json()["status"] == "ready"


def test_governed_overview_and_bounded_recent_events(client):
    overview = client.get("/api/v1/overview")
    assert overview.status_code == 200
    assert "generated_at" in overview.json()["meta"]

    recent = client.get("/api/v1/events/recent", params={"limit": 5})
    assert recent.status_code == 200
    body = recent.json()
    assert body["pagination"]["limit"] == 5
    assert len(body["data"]) <= 5


def test_trace_has_stable_not_found_contract(client):
    response = client.get("/api/v1/events/does-not-exist/trace")
    assert response.status_code == 404
    assert response.json()["code"] == "EVENT_NOT_FOUND"
    assert response.headers["X-Correlation-ID"]
