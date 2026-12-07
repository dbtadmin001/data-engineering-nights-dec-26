"""Bounded, asynchronous Open-Meteo enrichment primitives."""

from __future__ import annotations

import asyncio
import math
import random
import os
from collections import Counter, OrderedDict, deque
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from time import monotonic
from typing import Any

import aiohttp

from projects.flight_ops_intelligence.modules.settings import ConfigurationError


class WeatherStatus(StrEnum):
    SUCCESS = "SUCCESS"
    TIMEOUT = "TIMEOUT"
    RATE_LIMITED = "RATE_LIMITED"
    INVALID_REQUEST = "INVALID_REQUEST"
    PROVIDER_ERROR = "PROVIDER_ERROR"
    NETWORK_ERROR = "NETWORK_ERROR"
    RETRY_EXHAUSTED = "RETRY_EXHAUSTED"
    CIRCUIT_OPEN = "CIRCUIT_OPEN"
    NOT_REQUIRED = "NOT_REQUIRED"


@dataclass(frozen=True)
class WeatherSettings:
    url: str = "https://api.open-meteo.com/v1/forecast"
    timeout_seconds: float = 3.0
    max_concurrency: int = 32
    requests_per_second: float = 10.0
    max_attempts: int = 3
    backoff_base_seconds: float = 0.1
    backoff_max_seconds: float = 2.0
    jitter_seconds: float = 0.05
    coordinate_precision: int = 2
    weather_bucket_seconds: int = 900
    cache_ttl_seconds: float = 300.0
    cache_max_entries: int = 10_000
    circuit_failure_threshold: int = 5
    circuit_open_seconds: float = 30.0
    half_open_max_calls: int = 1
    async_capacity: int = 64
    enrichment_version: str = "1"

    def __post_init__(self) -> None:
        positive = (
            self.timeout_seconds,
            self.max_concurrency,
            self.requests_per_second,
            self.max_attempts,
            self.weather_bucket_seconds,
            self.cache_ttl_seconds,
            self.cache_max_entries,
            self.circuit_failure_threshold,
            self.circuit_open_seconds,
            self.half_open_max_calls,
            self.async_capacity,
        )
        if any(value <= 0 for value in positive):
            raise ConfigurationError("weather limits, timeouts, attempts and capacities must be positive")
        if not 0 <= self.coordinate_precision <= 6:
            raise ConfigurationError("OPEN_METEO_COORDINATE_PRECISION must be between 0 and 6")
        if self.backoff_base_seconds < 0 or self.backoff_max_seconds < self.backoff_base_seconds:
            raise ConfigurationError("invalid Open-Meteo backoff range")
        if self.jitter_seconds < 0:
            raise ConfigurationError("Open-Meteo jitter cannot be negative")

    @classmethod
    def from_environment(cls) -> WeatherSettings:
        def number(name: str, default: str, cast: type = float):
            try:
                return cast(os.getenv(name, default))
            except ValueError as error:
                raise ConfigurationError(f"{name} must be numeric") from error

        return cls(
            url=os.getenv("OPEN_METEO_URL", cls.url),
            timeout_seconds=number("OPEN_METEO_TIMEOUT_SECONDS", "3"),
            max_concurrency=number("OPEN_METEO_MAX_CONCURRENCY", "32", int),
            requests_per_second=number("OPEN_METEO_REQUESTS_PER_SECOND", "10"),
            max_attempts=number("OPEN_METEO_MAX_ATTEMPTS", "3", int),
            backoff_base_seconds=number("OPEN_METEO_BACKOFF_BASE_SECONDS", "0.1"),
            backoff_max_seconds=number("OPEN_METEO_BACKOFF_MAX_SECONDS", "2"),
            jitter_seconds=number("OPEN_METEO_JITTER_SECONDS", "0.05"),
            coordinate_precision=number("OPEN_METEO_COORDINATE_PRECISION", "2", int),
            weather_bucket_seconds=number("OPEN_METEO_WEATHER_BUCKET_SECONDS", "900", int),
            cache_ttl_seconds=number("OPEN_METEO_CACHE_TTL_SECONDS", "300"),
            cache_max_entries=number("OPEN_METEO_CACHE_MAX_ENTRIES", "10000", int),
            circuit_failure_threshold=number("OPEN_METEO_CIRCUIT_FAILURE_THRESHOLD", "5", int),
            circuit_open_seconds=number("OPEN_METEO_CIRCUIT_OPEN_SECONDS", "30"),
            half_open_max_calls=number("OPEN_METEO_HALF_OPEN_MAX_CALLS", "1", int),
            async_capacity=number("FLINK_WEATHER_ASYNC_CAPACITY", "64", int),
        )


class _RateLimiter:
    def __init__(self, rate: float) -> None:
        self.interval = 1.0 / rate
        self.next_at = 0.0
        self.lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self.lock:
            now = monotonic()
            wait = max(0.0, self.next_at - now)
            self.next_at = max(now, self.next_at) + self.interval
        if wait:
            await asyncio.sleep(wait)


class _CircuitBreaker:
    def __init__(self, settings: WeatherSettings) -> None:
        self.settings = settings
        self.state = "CLOSED"
        self.failures = 0
        self.opened_at = 0.0
        self.half_open_active = 0
        self.lock = asyncio.Lock()

    async def allow(self) -> bool:
        async with self.lock:
            if self.state == "OPEN" and monotonic() - self.opened_at >= self.settings.circuit_open_seconds:
                self.state = "HALF_OPEN"
                self.half_open_active = 0
            if self.state == "OPEN":
                return False
            if self.state == "HALF_OPEN":
                if self.half_open_active >= self.settings.half_open_max_calls:
                    return False
                self.half_open_active += 1
            return True

    async def success(self) -> None:
        async with self.lock:
            self.state, self.failures, self.half_open_active = "CLOSED", 0, 0

    async def failure(self) -> None:
        async with self.lock:
            if self.state == "HALF_OPEN":
                self.state, self.opened_at, self.half_open_active = "OPEN", monotonic(), 0
                return
            self.failures += 1
            if self.failures >= self.settings.circuit_failure_threshold:
                self.state, self.opened_at = "OPEN", monotonic()


class OpenMeteoClient:
    """One client per Flink subtask: pooled, rate-limited, cached and bounded."""

    TRANSIENT_HTTP = {429, 500, 502, 503, 504}

    def __init__(self, settings: WeatherSettings, session: aiohttp.ClientSession | None = None) -> None:
        self.settings = settings
        self._session = session
        self._owns_session = session is None
        self._semaphore = asyncio.Semaphore(settings.max_concurrency)
        self._rate = _RateLimiter(settings.requests_per_second)
        self._circuit = _CircuitBreaker(settings)
        self._cache: OrderedDict[tuple[float, float, int], tuple[float, dict[str, Any]]] = OrderedDict()
        self._cache_lock = asyncio.Lock()
        self.metrics: Counter[str] = Counter()
        self.latencies_ms: deque[float] = deque(maxlen=4096)
        self.active_requests = 0

    async def __aenter__(self) -> OpenMeteoClient:
        await self._ensure_session()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None:
            connector = aiohttp.TCPConnector(limit=self.settings.max_concurrency)
            self._session = aiohttp.ClientSession(
                connector=connector,
                timeout=aiohttp.ClientTimeout(total=self.settings.timeout_seconds),
            )
        return self._session

    async def close(self) -> None:
        if self._owns_session and self._session and not self._session.closed:
            await self._session.close()

    def _cache_key(self, latitude: float, longitude: float, event_time: str | None) -> tuple[float, float, int]:
        timestamp = datetime.fromisoformat(event_time.replace("Z", "+00:00")).timestamp() if event_time else 0
        return (
            round(latitude, self.settings.coordinate_precision),
            round(longitude, self.settings.coordinate_precision),
            int(timestamp // self.settings.weather_bucket_seconds),
        )

    async def _cached(self, key: tuple[float, float, int]) -> dict[str, Any] | None:
        async with self._cache_lock:
            item = self._cache.get(key)
            if item is None or monotonic() - item[0] >= self.settings.cache_ttl_seconds:
                if item:
                    self._cache.pop(key, None)
                self.metrics["cache_misses"] += 1
                return None
            self._cache.move_to_end(key)
            self.metrics["cache_hits"] += 1
            return dict(item[1])

    async def _put_cache(self, key: tuple[float, float, int], weather: dict[str, Any]) -> None:
        async with self._cache_lock:
            self._cache[key] = (monotonic(), dict(weather))
            self._cache.move_to_end(key)
            while len(self._cache) > self.settings.cache_max_entries:
                self._cache.popitem(last=False)

    async def enrich(self, event: dict[str, Any]) -> dict[str, Any]:
        if not event.get("weather_enrichment_required", False):
            self.metrics["bypassed_not_required"] += 1
            return attach_weather(event, WeatherStatus.NOT_REQUIRED, attempts=0)
        try:
            latitude, longitude = float(event["latitude"]), float(event["longitude"])
            if not math.isfinite(latitude) or not math.isfinite(longitude) or not (-90 <= latitude <= 90) or not (-180 <= longitude <= 180):
                raise ValueError("coordinates outside valid range")
        except (KeyError, TypeError, ValueError) as error:
            return attach_weather(event, WeatherStatus.INVALID_REQUEST, failure_message=str(error), attempts=0)

        key = self._cache_key(latitude, longitude, event.get("event_time"))
        cached = await self._cached(key)
        if cached is not None:
            return attach_weather(event, WeatherStatus.SUCCESS, weather=cached, attempts=0, cache_hit=True)
        if not await self._circuit.allow():
            self.metrics["circuit_open"] += 1
            return attach_weather(event, WeatherStatus.CIRCUIT_OPEN, failure_message="provider circuit is open", attempts=0)

        last_status, last_message = WeatherStatus.NETWORK_ERROR, ""
        started = monotonic()
        requested_at = _now()
        for attempt in range(1, self.settings.max_attempts + 1):
            retry_after = None
            try:
                async with self._semaphore:
                    self.active_requests += 1
                    self.metrics["requests_attempted"] += 1
                    await self._rate.acquire()
                    session = await self._ensure_session()
                    try:
                        async with session.get(
                            self.settings.url,
                            params={
                                "latitude": latitude,
                                "longitude": longitude,
                                "current": "wind_speed_10m,wind_direction_10m,weather_code",
                                "wind_speed_unit": "ms",
                                "timezone": "GMT",
                            },
                        ) as response:
                            retry_after = response.headers.get("Retry-After")
                            if response.status != 200:
                                last_status = (
                                    WeatherStatus.RATE_LIMITED
                                    if response.status == 429
                                    else WeatherStatus.INVALID_REQUEST
                                    if 400 <= response.status < 500
                                    else WeatherStatus.PROVIDER_ERROR
                                )
                                last_message = f"Open-Meteo HTTP {response.status}"
                                transient = response.status in self.TRANSIENT_HTTP
                            else:
                                weather = normalize_response(await response.json())
                                elapsed = (monotonic() - started) * 1000
                                self.latencies_ms.append(elapsed)
                                self.metrics["successful_enrichments"] += 1
                                if attempt > 1:
                                    self.metrics["retry_recoveries"] += 1
                                await self._circuit.success()
                                await self._put_cache(key, weather)
                                return attach_weather(
                                    event, WeatherStatus.SUCCESS, weather=weather, attempts=attempt,
                                    requested_at=requested_at, latency_ms=elapsed,
                                )
                    finally:
                        self.active_requests -= 1
            except asyncio.TimeoutError:
                last_status, last_message, transient = WeatherStatus.TIMEOUT, "Open-Meteo request timed out", True
                self.metrics["timeouts"] += 1
            except (aiohttp.ClientError, OSError) as error:
                last_status, last_message, transient = WeatherStatus.NETWORK_ERROR, str(error), True
            except (ValueError, TypeError, KeyError) as error:
                last_status, last_message, transient = WeatherStatus.PROVIDER_ERROR, f"malformed provider response: {error}", False

            if not transient:
                self.metrics[f"failure_{last_status.value.lower()}"] += 1
                return attach_weather(event, last_status, failure_message=last_message, attempts=attempt, requested_at=requested_at)
            if attempt < self.settings.max_attempts:
                self.metrics["retries"] += 1
                delay = min(self.settings.backoff_max_seconds, self.settings.backoff_base_seconds * 2 ** (attempt - 1))
                if retry_after:
                    try:
                        delay = max(delay, float(retry_after))
                    except ValueError:
                        pass
                await asyncio.sleep(delay + random.uniform(0, self.settings.jitter_seconds))

        await self._circuit.failure()
        self.metrics["failure_retry_exhausted"] += 1
        return attach_weather(
            event, WeatherStatus.RETRY_EXHAUSTED, failure_code=last_status.value,
            failure_message=last_message, attempts=self.settings.max_attempts, requested_at=requested_at,
        )

    def latency_summary(self) -> dict[str, float]:
        if not self.latencies_ms:
            return {"average_ms": 0.0, "p95_ms": 0.0}
        values = sorted(self.latencies_ms)
        return {
            "average_ms": sum(values) / len(values),
            "p95_ms": values[min(len(values) - 1, math.ceil(len(values) * 0.95) - 1)],
        }


def normalize_response(payload: dict[str, Any]) -> dict[str, Any]:
    current = payload["current"]
    units = payload.get("current_units", {})
    return {
        "provider_observation_time": str(current["time"]),
        "wind_speed": float(current["wind_speed_10m"]),
        "wind_speed_unit": str(units.get("wind_speed_10m", "m/s")),
        "wind_direction_degrees": float(current["wind_direction_10m"]),
        "weather_code": int(current["weather_code"]),
    }


def attach_weather(
    event: dict[str, Any],
    status: WeatherStatus,
    *,
    weather: dict[str, Any] | None = None,
    failure_code: str | None = None,
    failure_message: str | None = None,
    attempts: int,
    requested_at: str | None = None,
    latency_ms: float | None = None,
    cache_hit: bool = False,
) -> dict[str, Any]:
    result = dict(event)
    result["weather_enrichment_status"] = status.value
    result["weather_enrichment"] = {
        "provider": "OPEN_METEO",
        "request_time": requested_at,
        "response_time": _now(),
        "provider_observation_time": weather.get("provider_observation_time") if weather else None,
        "wind_speed": weather.get("wind_speed") if weather else None,
        "wind_speed_unit": weather.get("wind_speed_unit") if weather else None,
        "wind_direction_degrees": weather.get("wind_direction_degrees") if weather else None,
        "weather_code": weather.get("weather_code") if weather else None,
        "enrichment_latency_ms": round(latency_ms, 3) if latency_ms is not None else None,
        "status": status.value,
        "failure_code": failure_code or (status.value if status not in {WeatherStatus.SUCCESS, WeatherStatus.NOT_REQUIRED} else None),
        "failure_message": failure_message,
        "attempt_count": attempts,
        "weather_cache_hit": cache_hit,
        "enrichment_version": "1",
    }
    return result


def failure_evidence(event: dict[str, Any]) -> dict[str, Any]:
    enrichment = event["weather_enrichment"]
    return {
        "event_id": event.get("event_id"),
        "aircraft_id": event.get("aircraft_id"),
        "event_time": event.get("event_time"),
        "provider": enrichment["provider"],
        "request_location": {"latitude": event.get("latitude"), "longitude": event.get("longitude")},
        "status": enrichment["status"],
        "attempts": enrichment["attempt_count"],
        "failure_code": enrichment["failure_code"],
        "failure_message": enrichment["failure_message"],
        "first_request_time": enrichment["request_time"],
        "final_failure_time": enrichment["response_time"],
        "pipeline_version": "iteration-5",
    }


def _now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")
