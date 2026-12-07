from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from projects.flight_ops_intelligence.flink.models import KafkaRecordMetadata
from projects.flight_ops_intelligence.flink.validation import PIPELINE_VERSION, classify_record
from projects.flight_ops_intelligence.modules.opensky_ingestion import map_state_vector


def state_vector() -> list:
    return [
        "ABC123",
        " TEST  ",
        "Uganda",
        1_700_000_000,
        1_700_000_001,
        32.58,
        0.31,
        1000.0,
        False,
        120.0,
        90.0,
        0.0,
        None,
        1010.0,
        None,
        False,
        0,
    ]


def metadata() -> KafkaRecordMetadata:
    return KafkaRecordMetadata("aviation.aircraft.raw", 2, 41, datetime(2026, 1, 1, tzinfo=UTC))


def valid_payload() -> dict:
    return map_state_vector(state_vector()).to_dict()


def classify(payload) -> object:
    raw = payload if isinstance(payload, str) else json.dumps(payload)
    return classify_record(raw, metadata(), "test")


def test_valid_event_is_normalized_with_processing_metadata():
    payload = valid_payload()
    payload["aircraft_id"] = "ABC123"
    payload["callsign"] = " TEST  "
    result = classify(payload)
    assert result.route == "valid"
    assert result.payload["aircraft_id"] == "abc123"
    assert result.payload["callsign"] == "TEST"
    assert result.payload["event_time"].endswith("Z")
    assert result.payload["processing_metadata"] == {
        "flink_processed_at": result.payload["processing_metadata"]["flink_processed_at"],
        "validation_status": "VALID",
        "validation_version": "1",
        "pipeline_version": PIPELINE_VERSION,
        "environment": "test",
    }


@pytest.mark.parametrize(
    "payload,code,category",
    [
        ("{no", "MALFORMED_JSON", "DESERIALIZATION_FAILURE"),
        (json.dumps([]), "JSON_NOT_OBJECT", "DESERIALIZATION_FAILURE"),
        (lambda value: value.update(schema_version=2), "UNSUPPORTED_SCHEMA_VERSION", "SCHEMA_FAILURE"),
        (lambda value: value.pop("event_id"), "MISSING_REQUIRED_FIELD", "SCHEMA_FAILURE"),
        (lambda value: value.update(latitude="north"), "INCOMPATIBLE_FIELD_TYPE", "SCHEMA_FAILURE"),
        (lambda value: value.update(event_time="not-a-time"), "INVALID_TIMESTAMP", "FIELD_VALIDATION_FAILURE"),
        (lambda value: value.update(latitude=91), "TYPE_ERROR", "FIELD_VALIDATION_FAILURE"),
        (lambda value: value.update(velocity_mps=-1), "NEGATIVE_VELOCITY", "FIELD_VALIDATION_FAILURE"),
        (
            lambda value: value.update(altitude_feet=value["altitude_feet"] + 10),
            "ALTITUDE_CONVERSION_MISMATCH",
            "FIELD_VALIDATION_FAILURE",
        ),
        (lambda value: value.update(unexpected=True), "UNKNOWN_FIELD", "SCHEMA_FAILURE"),
    ],
)
def test_failures_are_classified_and_preserve_kafka_metadata(payload, code, category):
    if callable(payload):
        value = valid_payload()
        payload(value)
    else:
        value = payload
    result = classify(value)
    assert result.route == "quarantine"
    assert result.payload.error_code == code
    assert result.payload.error_category == category
    assert result.payload.kafka_partition == 2
    assert result.payload.kafka_offset == 41
    assert result.payload.pipeline_version == PIPELINE_VERSION


def test_missing_optional_fields_are_normalized_to_null():
    payload = valid_payload()
    for field in ("callsign", "altitude_meters", "altitude_feet", "velocity_mps", "heading_degrees"):
        payload.pop(field)
    result = classify(payload)
    assert result.route == "valid"
    assert result.payload["callsign"] is None
    assert result.payload["altitude_meters"] is None


def test_quarantine_wire_value_is_valid_json():
    result = classify("{bad")
    marker, payload = result.wire_value().split("\t", 1)
    assert marker == "Q"
    assert json.loads(payload)["error_code"] == "MALFORMED_JSON"
