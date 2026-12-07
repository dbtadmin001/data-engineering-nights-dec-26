from datetime import UTC, datetime

from projects.flight_ops_intelligence.modules.opensky_ingestion import map_state_vector

from .test_canonical import state_vector


def test_canonical_contract_required_fields_and_types():
    payload = map_state_vector(state_vector(), ingested_at=datetime(2026, 1, 1, tzinfo=UTC)).to_dict()
    required = {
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
    assert set(payload) == required
    assert payload["schema_version"] == 1
    assert payload["event_type"] == "AIRCRAFT_POSITION"
    assert payload["event_time"].endswith("Z")
