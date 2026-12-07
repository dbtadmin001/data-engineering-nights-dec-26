"""Pure deserialization, technical validation, and normalization."""

from __future__ import annotations

import json
import math
from datetime import UTC
from typing import Any

from projects.flight_ops_intelligence.modules.canonical import (
    CanonicalFlightEvent,
    EventValidationError,
    METERS_TO_FEET,
)

from .models import ClassificationResult, KafkaRecordMetadata, ProcessingFailure, utc_now_text

PIPELINE_VERSION = "2.0.0"
VALIDATION_VERSION = "1"
EXPECTED_FIELDS = {
    "schema_version",
    "event_id",
    "event_type",
    "source",
    "aircraft_id",
    "callsign",
    "event_time",
    "ingested_at",
    "latitude",
    "longitude",
    "altitude_meters",
    "altitude_feet",
    "velocity_mps",
    "heading_degrees",
    "on_ground",
    "source_metadata",
}
REQUIRED_FIELDS = EXPECTED_FIELDS - {
    "callsign",
    "altitude_meters",
    "altitude_feet",
    "velocity_mps",
    "heading_degrees",
}


class ClassifiedError(ValueError):
    def __init__(self, category: str, code: str, stage: str, message: str):
        super().__init__(message)
        self.category = category
        self.code = code
        self.stage = stage


def _deserialize(raw: str) -> tuple[dict[str, Any], CanonicalFlightEvent]:
    try:
        payload = json.loads(raw)
    except (json.JSONDecodeError, TypeError) as error:
        raise ClassifiedError("DESERIALIZATION_FAILURE", "MALFORMED_JSON", "deserialize", str(error)) from error
    if not isinstance(payload, dict):
        raise ClassifiedError("DESERIALIZATION_FAILURE", "JSON_NOT_OBJECT", "deserialize", "payload must be an object")
    missing = sorted(REQUIRED_FIELDS - payload.keys())
    if missing:
        raise ClassifiedError(
            "SCHEMA_FAILURE", "MISSING_REQUIRED_FIELD", "schema_validation", f"missing fields: {', '.join(missing)}"
        )
    unknown = sorted(payload.keys() - EXPECTED_FIELDS)
    if unknown:
        raise ClassifiedError(
            "SCHEMA_FAILURE", "UNKNOWN_FIELD", "schema_validation", f"unknown fields: {', '.join(unknown)}"
        )
    if payload.get("schema_version") != 1:
        raise ClassifiedError(
            "SCHEMA_FAILURE", "UNSUPPORTED_SCHEMA_VERSION", "schema_validation", "only schema_version 1 is supported"
        )
    for field in ("latitude", "longitude", "altitude_meters", "altitude_feet", "velocity_mps", "heading_degrees"):
        value = payload.get(field)
        if value is not None and (isinstance(value, bool) or not isinstance(value, (int, float))):
            raise ClassifiedError(
                "SCHEMA_FAILURE",
                "INCOMPATIBLE_FIELD_TYPE",
                "schema_validation",
                f"{field} must be numeric or null",
            )
    hydrated = dict(payload)
    for field in ("callsign", "altitude_meters", "altitude_feet", "velocity_mps", "heading_degrees"):
        hydrated.setdefault(field, None)
    try:
        return payload, CanonicalFlightEvent.from_json(json.dumps(hydrated))
    except (EventValidationError, TypeError, ValueError, KeyError) as error:
        code = "INVALID_TIMESTAMP" if "timestamp" in str(error).lower() or "isoformat" in str(error).lower() else "TYPE_ERROR"
        raise ClassifiedError("FIELD_VALIDATION_FAILURE", code, "field_validation", str(error)) from error


def _technical_validation(event: CanonicalFlightEvent) -> None:
    if not event.event_id.strip():
        raise ClassifiedError("FIELD_VALIDATION_FAILURE", "EMPTY_EVENT_ID", "field_validation", "event_id is required")
    if event.velocity_mps is not None and event.velocity_mps < 0:
        raise ClassifiedError(
            "FIELD_VALIDATION_FAILURE", "NEGATIVE_VELOCITY", "field_validation", "velocity_mps cannot be negative"
        )
    if event.altitude_meters is not None and not math.isfinite(event.altitude_meters):
        raise ClassifiedError(
            "FIELD_VALIDATION_FAILURE", "INVALID_ALTITUDE", "field_validation", "altitude_meters must be finite"
        )
    if (event.altitude_meters is None) != (event.altitude_feet is None):
        raise ClassifiedError(
            "FIELD_VALIDATION_FAILURE",
            "ALTITUDE_UNIT_PAIR_MISMATCH",
            "field_validation",
            "altitude_meters and altitude_feet must both be present or null",
        )
    if event.altitude_meters is not None:
        expected_feet = event.altitude_meters * METERS_TO_FEET
        if not math.isclose(event.altitude_feet or 0, expected_feet, rel_tol=0, abs_tol=0.5):
            raise ClassifiedError(
                "FIELD_VALIDATION_FAILURE",
                "ALTITUDE_CONVERSION_MISMATCH",
                "field_validation",
                "altitude_feet is inconsistent with altitude_meters",
            )


def _normalize(event: CanonicalFlightEvent, environment: str) -> dict[str, Any]:
    normalized = event.to_dict()
    normalized["aircraft_id"] = event.aircraft_id.strip().lower()
    normalized["callsign"] = event.callsign.strip() or None if event.callsign else None
    normalized["source"] = event.source.strip().lower()
    normalized["latitude"] = float(event.latitude)
    normalized["longitude"] = float(event.longitude)
    normalized["processing_metadata"] = {
        "flink_processed_at": utc_now_text(),
        "validation_status": "VALID",
        "validation_version": VALIDATION_VERSION,
        "pipeline_version": PIPELINE_VERSION,
        "environment": environment,
    }
    return normalized


def classify_record(raw: bytes | str, metadata: KafkaRecordMetadata, environment: str) -> ClassificationResult:
    raw_text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
    payload: dict[str, Any] = {}
    try:
        payload, event = _deserialize(raw_text)
        _technical_validation(event)
        return ClassificationResult("valid", _normalize(event, environment))
    except ClassifiedError as error:
        failure = ProcessingFailure(
            error_category=error.category,
            error_code=error.code,
            error_message=str(error)[:1000],
            pipeline_stage=error.stage,
            raw_payload=raw_text[:65536],
            kafka_topic=metadata.topic,
            kafka_partition=metadata.partition,
            kafka_offset=metadata.offset,
            kafka_received_at=metadata.received_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
            event_id=str(payload.get("event_id")) if payload.get("event_id") is not None else None,
            aircraft_id=str(payload.get("aircraft_id")) if payload.get("aircraft_id") is not None else None,
            quarantined_at=utc_now_text(),
            pipeline_version=PIPELINE_VERSION,
        )
        return ClassificationResult("quarantine", failure)
