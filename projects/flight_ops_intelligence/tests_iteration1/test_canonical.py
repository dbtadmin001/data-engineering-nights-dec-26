from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from projects.flight_ops_intelligence.modules.canonical import (
    CanonicalFlightEvent,
    EventValidationError,
    event_identifier,
)
from projects.flight_ops_intelligence.modules.opensky_ingestion import map_state_vector, retryable_http_status


def state_vector() -> list:
    return [
        "3c675a",
        "DLH123 ",
        "Germany",
        1_700_000_000,
        1_700_000_001,
        32.58,
        0.31,
        1524.0,
        False,
        210.5,
        91.0,
        0.0,
        None,
        1550.0,
        "7000",
        False,
        0,
    ]


def test_opensky_mapping_and_altitude_conversion():
    event = map_state_vector(state_vector(), ingested_at=datetime(2026, 1, 1, tzinfo=UTC))
    assert event.aircraft_id == "3c675a"
    assert event.callsign == "DLH123"
    assert event.latitude == 0.31
    assert event.longitude == 32.58
    assert event.altitude_feet == pytest.approx(5000.0)
    assert event.event_time == datetime.fromtimestamp(1_700_000_000, tz=UTC)
    assert event.kafka_key == "3c675a"


@pytest.mark.parametrize(
    "mutator,match",
    [
        (lambda state: state[:5], "at least 17"),
        (lambda state: state.__setitem__(0, None) or state, "icao24"),
        (lambda state: state.__setitem__(3, None) or state, "time_position"),
        (lambda state: state.__setitem__(5, None) or state, "coordinates"),
        (lambda state: state.__setitem__(6, 91) or state, "latitude"),
    ],
)
def test_invalid_source_records_are_explicit(mutator, match):
    with pytest.raises(EventValidationError, match=match):
        map_state_vector(mutator(state_vector()))


def test_event_id_is_deterministic_and_changes_with_observation():
    first = map_state_vector(state_vector())
    second = map_state_vector(state_vector())
    changed = state_vector()
    changed[3] += 1
    assert first.event_id == second.event_id
    assert first.event_id != map_state_vector(changed).event_id
    assert event_identifier("abc123", None, "fingerprint") == event_identifier("abc123", None, "fingerprint")


def test_serialization_round_trip():
    event = map_state_vector(state_vector())
    restored = CanonicalFlightEvent.from_json(event.to_json())
    assert restored == event
    assert json.loads(event.to_json())["schema_version"] == 1


def test_timestamp_requires_timezone():
    event = map_state_vector(state_vector())
    values = event.to_dict()
    values["event_time"] = datetime(2026, 1, 1)
    with pytest.raises(EventValidationError, match="timezone"):
        CanonicalFlightEvent(**values)


def test_retry_classification():
    assert retryable_http_status(408)
    assert retryable_http_status(429)
    assert retryable_http_status(503)
    assert not retryable_http_status(400)
    assert not retryable_http_status(401)
