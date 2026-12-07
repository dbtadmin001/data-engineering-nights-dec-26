from __future__ import annotations

import asyncio
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from projects.flight_ops_intelligence.flink.weather import OpenMeteoClient, WeatherSettings


class Provider(BaseHTTPRequestHandler):
    calls = 0
    active = 0
    max_active = 0
    statuses: list[int] = []
    delay = 0.0
    malformed = False
    lock = threading.Lock()

    def do_GET(self):
        with self.lock:
            type(self).calls += 1
            type(self).active += 1
            type(self).max_active = max(type(self).max_active, type(self).active)
            status = type(self).statuses.pop(0) if type(self).statuses else 200
        time.sleep(type(self).delay)
        payload = (
            {"bad": True}
            if type(self).malformed
            else {
                "current": {
                    "time": "2026-07-30T10:00",
                    "wind_speed_10m": 4.2,
                    "wind_direction_10m": 180,
                    "weather_code": 1,
                },
                "current_units": {"wind_speed_10m": "m/s"},
            }
        )
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionAbortedError):
            pass  # expected when the client timeout closes the socket
        finally:
            with self.lock:
                type(self).active -= 1

    def log_message(self, *_):
        return


def event(required=True, aircraft="abc", latitude=0.31):
    return {
        "event_id": aircraft,
        "aircraft_id": aircraft,
        "event_time": "2026-07-30T10:01:00Z",
        "latitude": latitude,
        "longitude": 32.58,
        "weather_enrichment_required": required,
    }


def run(coro):
    return asyncio.run(coro)


def setup_function():
    Provider.calls, Provider.active, Provider.max_active = 0, 0, 0
    Provider.statuses, Provider.delay, Provider.malformed = [], 0.0, False


def with_server(test):
    server = ThreadingHTTPServer(("127.0.0.1", 0), Provider)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        return test(f"http://127.0.0.1:{server.server_port}/forecast")
    finally:
        server.shutdown()


def settings(url, **overrides):
    values = {
        "url": url,
        "timeout_seconds": 0.5,
        "max_concurrency": 3,
        "requests_per_second": 1000,
        "max_attempts": 3,
        "backoff_base_seconds": 0,
        "backoff_max_seconds": 0,
        "jitter_seconds": 0,
        "cache_ttl_seconds": 0.1,
    }
    values.update(overrides)
    return WeatherSettings(**values)


def test_success_cache_and_stable_schema():
    async def scenario(url):
        async with OpenMeteoClient(settings(url)) as client:
            first = await client.enrich(event())
            second = await client.enrich(event())
            assert first["weather_enrichment_status"] == "SUCCESS"
            assert first["weather_enrichment"]["wind_speed_unit"] == "m/s"
            assert second["weather_enrichment"]["weather_cache_hit"] is True
            assert set(first["weather_enrichment"]) == set(second["weather_enrichment"])
            assert Provider.calls == 1
    with_server(lambda url: run(scenario(url)))


def test_not_required_never_calls_provider():
    async def scenario(url):
        async with OpenMeteoClient(settings(url)) as client:
            result = await client.enrich(event(False))
            assert result["weather_enrichment_status"] == "NOT_REQUIRED"
            assert Provider.calls == 0
    with_server(lambda url: run(scenario(url)))


def test_retry_recovery_and_exhaustion():
    async def scenario(url):
        Provider.statuses = [503, 200]
        async with OpenMeteoClient(settings(url)) as client:
            assert (await client.enrich(event()))["weather_enrichment_status"] == "SUCCESS"
            Provider.statuses = [429, 429, 429]
            failed = await client.enrich(event(aircraft="two", latitude=1.31))
            assert failed["weather_enrichment_status"] == "RETRY_EXHAUSTED"
            assert failed["weather_enrichment"]["failure_code"] == "RATE_LIMITED"
    with_server(lambda url: run(scenario(url)))


def test_permanent_4xx_and_malformed_response():
    async def scenario(url):
        Provider.statuses = [400]
        async with OpenMeteoClient(settings(url)) as client:
            invalid = await client.enrich(event())
            assert invalid["weather_enrichment_status"] == "INVALID_REQUEST"
            Provider.malformed = True
            malformed = await client.enrich(event(aircraft="two", latitude=1.31))
            assert malformed["weather_enrichment_status"] == "PROVIDER_ERROR"
    with_server(lambda url: run(scenario(url)))


def test_timeout_cache_expiry_and_bounded_concurrent_load():
    async def scenario(url):
        Provider.delay = 0.1
        async with OpenMeteoClient(settings(url, timeout_seconds=0.03, max_attempts=1)) as client:
            assert (await client.enrich(event()))["weather_enrichment_status"] == "RETRY_EXHAUSTED"
        await asyncio.sleep(0.12)
        Provider.max_active = 0
        Provider.delay = 0.08
        async with OpenMeteoClient(settings(url, timeout_seconds=1, max_attempts=1)) as client:
            started = time.monotonic()
            await asyncio.gather(*(client.enrich(event(aircraft=str(i), latitude=i + 0.1)) for i in range(6)))
            elapsed = time.monotonic() - started
            assert Provider.max_active <= 3
            assert Provider.max_active >= 2
            assert elapsed < 0.4
            first = await client.enrich(event(latitude=20.1))
            await asyncio.sleep(0.12)
            second = await client.enrich(event(latitude=20.1))
            assert first["weather_enrichment"]["weather_cache_hit"] is False
            assert second["weather_enrichment"]["weather_cache_hit"] is False
    with_server(lambda url: run(scenario(url)))


def test_invalid_coordinates_and_circuit_open():
    async def scenario(url):
        async with OpenMeteoClient(settings(url, circuit_failure_threshold=1, max_attempts=1)) as client:
            assert (await client.enrich(event(latitude=999)))["weather_enrichment_status"] == "INVALID_REQUEST"
            Provider.statuses = [500]
            await client.enrich(event(latitude=1))
            assert (await client.enrich(event(latitude=2)))["weather_enrichment_status"] == "CIRCUIT_OPEN"
    with_server(lambda url: run(scenario(url)))
