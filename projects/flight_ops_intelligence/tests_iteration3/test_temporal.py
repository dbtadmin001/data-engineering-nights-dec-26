from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from projects.flight_ops_intelligence.flink.event_time_job import prepare_event
from projects.flight_ops_intelligence.flink.temporal import (
    MIN_WATERMARK,
    TemporalValidationError,
    classify_event_time,
    deduplication_key,
    duplicate_event_record,
    event_timestamp_ms,
    late_event_record,
)


def event() -> dict:
    return {
        "event_id": "event-1",
        "aircraft_id": "abc123",
        "event_time": "2026-01-01T00:00:00Z",
    }


def test_timestamp_extraction_uses_canonical_event_time():
    expected = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp() * 1000)
    assert event_timestamp_ms(event()) == expected


@pytest.mark.parametrize("value,code", [({}, "MISSING_EVENT_TIME"), ({"event_time": "bad"}, "MALFORMED_EVENT_TIME")])
def test_unusable_event_time_is_explicit(value, code):
    with pytest.raises(TemporalValidationError) as error:
        event_timestamp_ms(value)
    assert error.value.code == code


def test_temporal_classifications():
    processing = 1_000_000
    assert classify_event_time(999_000, processing, MIN_WATERMARK, 30_000, 100_000, 5_000).classification == "ON_TIME"
    assert (
        classify_event_time(985_000, processing, 980_000, 30_000, 100_000, 5_000).classification
        == "OUT_OF_ORDER_ACCEPTED"
    )
    late = classify_event_time(979_000, processing, 980_000, 30_000, 100_000, 5_000)
    assert late.classification == "LATE"
    assert late.lateness_ms == 1000
    assert classify_event_time(800_000, processing, 780_000, 30_000, 100_000, 5_000).classification == "STALE"
    assert classify_event_time(1_006_000, processing, 980_000, 30_000, 100_000, 5_000).classification == "FUTURE_DATED"


def test_deduplication_key_is_deterministic():
    assert deduplication_key(event()) == "event-1"
    assert deduplication_key(event()) == deduplication_key(dict(event()))
    with pytest.raises(TemporalValidationError, match="event_id"):
        deduplication_key({})


def test_prepare_event_never_crashes_on_malformed_input():
    prepared = json.loads(prepare_event("{bad"))
    assert prepared["event"] is None
    assert prepared["error_code"] == "MALFORMED_VALID_EVENT"
    assert isinstance(prepared["timestamp_ms"], int)


def test_late_and_duplicate_audit_contracts():
    decision = classify_event_time(979_000, 1_000_000, 980_000, 30_000, 100_000, 5_000)
    late = json.loads(late_event_record(event(), decision, "LATE", 1_000_000))
    assert late["classification"] == "LATE"
    assert late["lateness_ms"] == 1000
    duplicate = json.loads(duplicate_event_record(event(), 900_000, 1_000_000))
    assert duplicate["event_id"] == "event-1"
    assert duplicate["first_seen_at"] < duplicate["duplicate_seen_at"]
