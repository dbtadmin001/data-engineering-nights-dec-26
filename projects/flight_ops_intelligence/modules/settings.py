"""Validated environment configuration for Iteration 1 ingestion."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path


class ConfigurationError(ValueError):
    pass


def _number(name: str, default: str, cast):
    try:
        return cast(os.getenv(name, default))
    except ValueError as error:
        raise ConfigurationError(f"{name} has an invalid value") from error


def _opensky_credentials() -> tuple[str | None, str | None]:
    client_id = os.getenv("OPENSKY_CLIENT_ID") or None
    client_secret = os.getenv("OPENSKY_CLIENT_SECRET") or None
    credentials_file = os.getenv("OPENSKY_CREDENTIALS_FILE")
    if (client_id or client_secret) or not credentials_file:
        return client_id, client_secret
    path = Path(credentials_file)
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ConfigurationError("OpenSky credentials file could not be read") from error
    if not isinstance(value, dict):
        raise ConfigurationError("OpenSky credentials file must contain a JSON object")
    return (
        value.get("clientId") or value.get("client_id"),
        value.get("clientSecret") or value.get("client_secret"),
    )


@dataclass(frozen=True)
class IngestionSettings:
    environment: str
    source: str
    opensky_url: str
    opensky_token_url: str
    opensky_client_id: str | None
    opensky_client_secret: str | None
    poll_interval_seconds: float
    request_timeout_seconds: float
    max_retries: int
    bounds: tuple[float, float, float, float]
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_acks: str
    kafka_retries: int
    kafka_delivery_timeout_ms: int
    simulator_seed: int
    simulator_event_count: int
    simulator_interval_seconds: float
    simulator_invalid_percent: float
    simulator_duplicate_percent: float
    simulator_low_altitude_percent: float
    log_level: str

    def __post_init__(self) -> None:
        if self.environment not in {"dev", "test", "prod"}:
            raise ConfigurationError("FLIGHT_ENVIRONMENT must be dev, test, or prod")
        if self.source not in {"opensky", "simulator"}:
            raise ConfigurationError("FLIGHT_SOURCE must be opensky or simulator")
        if bool(self.opensky_client_id) != bool(self.opensky_client_secret):
            raise ConfigurationError("OpenSky client ID and secret must be supplied together")
        if not self.kafka_bootstrap_servers or not self.kafka_topic:
            raise ConfigurationError("Kafka brokers and raw topic are required")
        lamin, lomin, lamax, lomax = self.bounds
        if not (-90 <= lamin < lamax <= 90 and -180 <= lomin < lomax <= 180):
            raise ConfigurationError("FLIGHT_BOUNDING_BOX is invalid")
        for name, value in {
            "SIMULATOR_INVALID_PERCENT": self.simulator_invalid_percent,
            "SIMULATOR_DUPLICATE_PERCENT": self.simulator_duplicate_percent,
            "SIMULATOR_LOW_ALTITUDE_PERCENT": self.simulator_low_altitude_percent,
        }.items():
            if not 0 <= value <= 100:
                raise ConfigurationError(f"{name} must be between 0 and 100")

    @classmethod
    def from_environment(cls) -> IngestionSettings:
        try:
            bounds = tuple(float(item) for item in os.getenv("FLIGHT_BOUNDING_BOX", "-90,-180,90,180").split(","))
        except ValueError as error:
            raise ConfigurationError("FLIGHT_BOUNDING_BOX must contain four numbers") from error
        if len(bounds) != 4:
            raise ConfigurationError("FLIGHT_BOUNDING_BOX must contain four numbers")
        opensky_client_id, opensky_client_secret = _opensky_credentials()
        return cls(
            environment=os.getenv("FLIGHT_ENVIRONMENT", "dev"),
            source=os.getenv("FLIGHT_SOURCE", "simulator"),
            opensky_url=os.getenv("OPENSKY_URL", "https://opensky-network.org/api/states/all"),
            opensky_token_url=os.getenv(
                "OPENSKY_TOKEN_URL",
                "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token",
            ),
            opensky_client_id=opensky_client_id,
            opensky_client_secret=opensky_client_secret,
            poll_interval_seconds=_number("OPENSKY_POLL_INTERVAL_SECONDS", "10", float),
            request_timeout_seconds=_number("OPENSKY_REQUEST_TIMEOUT_SECONDS", "20", float),
            max_retries=_number("OPENSKY_MAX_RETRIES", "3", int),
            bounds=bounds,  # type: ignore[arg-type]
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            kafka_topic=os.getenv("KAFKA_RAW_TOPIC", "aviation.aircraft.raw"),
            kafka_acks=os.getenv("KAFKA_ACKS", "all"),
            kafka_retries=_number("KAFKA_RETRIES", "5", int),
            kafka_delivery_timeout_ms=_number("KAFKA_DELIVERY_TIMEOUT_MS", "30000", int),
            simulator_seed=_number("SIMULATOR_SEED", "42", int),
            simulator_event_count=_number("SIMULATOR_EVENT_COUNT", "20", int),
            simulator_interval_seconds=_number("SIMULATOR_INTERVAL_SECONDS", "0", float),
            simulator_invalid_percent=_number("SIMULATOR_INVALID_PERCENT", "10", float),
            simulator_duplicate_percent=_number("SIMULATOR_DUPLICATE_PERCENT", "10", float),
            simulator_low_altitude_percent=_number("SIMULATOR_LOW_ALTITUDE_PERCENT", "30", float),
            log_level=os.getenv("FLIGHT_LOG_LEVEL", "INFO"),
        )
