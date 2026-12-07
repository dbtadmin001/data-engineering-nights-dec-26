"""Externalized Iteration 2 Flink configuration."""

from __future__ import annotations

import os
from dataclasses import dataclass

from projects.flight_ops_intelligence.modules.settings import ConfigurationError


def _integer(name: str, default: str) -> int:
    try:
        return int(os.getenv(name, default))
    except ValueError as error:
        raise ConfigurationError(f"{name} must be an integer") from error


def _float(name: str, default: str) -> float:
    try:
        return float(os.getenv(name, default))
    except ValueError as error:
        raise ConfigurationError(f"{name} must be numeric") from error


@dataclass(frozen=True)
class FlinkSettings:
    environment: str
    brokers: str
    raw_topic: str
    valid_topic: str
    quarantine_topic: str
    consumer_group: str
    startup_mode: str
    checkpoint_interval_ms: int
    checkpoint_timeout_ms: int
    checkpoint_min_pause_ms: int
    checkpoint_max_concurrent: int
    checkpoint_tolerable_failures: int
    checkpoint_storage: str
    connector_jar: str | None
    unique_topic: str
    late_topic: str
    duplicate_topic: str
    max_out_of_order_seconds: int
    idle_source_timeout_seconds: int
    maximum_event_age_seconds: int
    maximum_future_skew_seconds: int
    deduplication_ttl_seconds: int
    emit_duplicate_records: bool
    state_backend: str
    altitude_threshold_feet: float
    maximum_altitude_threshold_feet: float
    enrich_on_ground: bool
    enrichment_required_topic: str
    enrichment_not_required_topic: str

    def __post_init__(self) -> None:
        if self.environment not in {"dev", "test", "prod"}:
            raise ConfigurationError("FLIGHT_ENVIRONMENT must be dev, test, or prod")
        if self.startup_mode not in {"earliest-offset", "latest-offset", "group-offsets"}:
            raise ConfigurationError("FLINK_KAFKA_STARTUP_MODE is invalid")
        if not all((self.brokers, self.raw_topic, self.valid_topic, self.quarantine_topic, self.consumer_group)):
            raise ConfigurationError("Flink Kafka settings cannot be empty")
        if min(
            self.checkpoint_interval_ms,
            self.checkpoint_timeout_ms,
            self.checkpoint_max_concurrent,
        ) <= 0:
            raise ConfigurationError("checkpoint interval, timeout and concurrency must be positive")
        if min(
            self.max_out_of_order_seconds,
            self.idle_source_timeout_seconds,
            self.maximum_event_age_seconds,
            self.maximum_future_skew_seconds,
            self.deduplication_ttl_seconds,
        ) < 0:
            raise ConfigurationError("event-time and TTL settings cannot be negative")
        if self.deduplication_ttl_seconds <= self.max_out_of_order_seconds:
            raise ConfigurationError("deduplication TTL must exceed maximum out-of-order delay")
        if self.state_backend not in {"hashmap", "rocksdb"}:
            raise ConfigurationError("FLINK_STATE_BACKEND must be hashmap or rocksdb")
        from .rules import validate_threshold

        validate_threshold(self.altitude_threshold_feet, self.maximum_altitude_threshold_feet)

    @classmethod
    def from_environment(cls) -> FlinkSettings:
        return cls(
            environment=os.getenv("FLIGHT_ENVIRONMENT", "dev"),
            brokers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            raw_topic=os.getenv("KAFKA_RAW_TOPIC", "aviation.aircraft.raw"),
            valid_topic=os.getenv("KAFKA_VALID_TOPIC", "aviation.aircraft.valid"),
            quarantine_topic=os.getenv("KAFKA_INVALID_TOPIC", "aviation.aircraft.invalid"),
            consumer_group=os.getenv("FLINK_KAFKA_CONSUMER_GROUP", "flight-interceptor-validation-dev"),
            startup_mode=os.getenv("FLINK_KAFKA_STARTUP_MODE", "group-offsets"),
            checkpoint_interval_ms=_integer("FLINK_CHECKPOINT_INTERVAL_MS", "10000"),
            checkpoint_timeout_ms=_integer("FLINK_CHECKPOINT_TIMEOUT_MS", "60000"),
            checkpoint_min_pause_ms=_integer("FLINK_CHECKPOINT_MIN_PAUSE_MS", "5000"),
            checkpoint_max_concurrent=_integer("FLINK_CHECKPOINT_MAX_CONCURRENT", "1"),
            checkpoint_tolerable_failures=_integer("FLINK_CHECKPOINT_TOLERABLE_FAILURES", "2"),
            checkpoint_storage=os.getenv("FLINK_CHECKPOINT_STORAGE", "file:///tmp/flink-checkpoints"),
            connector_jar=os.getenv("FLINK_KAFKA_CONNECTOR_JAR") or None,
            unique_topic=os.getenv("KAFKA_UNIQUE_TOPIC", "aviation.aircraft.unique"),
            late_topic=os.getenv("KAFKA_LATE_TOPIC", "aviation.aircraft.late"),
            duplicate_topic=os.getenv("KAFKA_DUPLICATE_TOPIC", "aviation.aircraft.duplicates"),
            max_out_of_order_seconds=_integer("FLINK_MAX_OUT_OF_ORDER_SECONDS", "30"),
            idle_source_timeout_seconds=_integer("FLINK_IDLE_SOURCE_TIMEOUT_SECONDS", "60"),
            maximum_event_age_seconds=_integer("FLINK_MAX_EVENT_AGE_SECONDS", "3600"),
            maximum_future_skew_seconds=_integer("FLINK_MAX_FUTURE_SKEW_SECONDS", "60"),
            deduplication_ttl_seconds=_integer("FLINK_DEDUPLICATION_TTL_SECONDS", "86400"),
            emit_duplicate_records=os.getenv("FLINK_EMIT_DUPLICATE_RECORDS", "true").lower() in {"1", "true", "yes"},
            state_backend=os.getenv("FLINK_STATE_BACKEND", "hashmap"),
            altitude_threshold_feet=_float("FLIGHT_LOW_ALTITUDE_THRESHOLD_FEET", "5000"),
            maximum_altitude_threshold_feet=_float("FLIGHT_MAX_ALTITUDE_THRESHOLD_FEET", "60000"),
            enrich_on_ground=os.getenv("FLIGHT_ENRICH_ON_GROUND", "true").lower() in {"1", "true", "yes"},
            enrichment_required_topic=os.getenv(
                "KAFKA_ENRICHMENT_REQUIRED_TOPIC", "aviation.aircraft.enrichment_required"
            ),
            enrichment_not_required_topic=os.getenv(
                "KAFKA_ENRICHMENT_NOT_REQUIRED_TOPIC", "aviation.aircraft.enrichment_not_required"
            ),
        )
