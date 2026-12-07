from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

from projects.flight_ops_intelligence.airports.loader import ReferenceSettings, publish_snapshot
from projects.flight_ops_intelligence.airports.reference import (
    Airport, MatchPolicy, airport_from_dict, benchmark, brute_force, build_grid,
    candidate_cell_keys, load_airports, nearest_airport,
)


HEADER = (
    "id,ident,type,name,latitude_deg,longitude_deg,elevation_ft,continent,"
    "iso_country,iso_region,municipality,scheduled_service\n"
)


def row(identifier, ident, airport_type, name, lat, lon):
    return f"{identifier},{ident},{airport_type},{name},{lat},{lon},100,AF,UG,UG-C,Kampala,yes\n"


def airport(identifier, ident, lat, lon, version="v1"):
    return Airport(
        identifier, ident, ident, "medium_airport", lat, lon, 100, "UG", "Kampala",
        True, True, version, "2026-07-30T00:00:00Z",
    )


def test_loading_validation_duplicates_and_version(tmp_path: Path):
    source = tmp_path / "airports.csv"
    source.write_text(
        HEADER
        + row("1", "HUEN", "large_airport", "Entebbe", 0.0424, 32.4435)
        + row("1", "DUPID", "medium_airport", "Duplicate ID", 1, 1)
        + row("2", "HUEN", "medium_airport", "Duplicate Ident", 1, 1)
        + row("3", "HEL", "heliport", "Unsupported", 1, 1)
        + row("4", "BAD", "small_airport", "Bad", 95, 1),
        encoding="utf-8",
    )
    valid, invalid, version = load_airports(source, MatchPolicy())
    assert len(valid) == 1
    assert {item.error_code for item in invalid} == {
        "DUPLICATE_AIRPORT_ID", "DUPLICATE_IDENTIFIER",
        "UNSUPPORTED_AIRPORT_TYPE", "INVALID_COORDINATE",
    }
    assert len(version) == 64
    assert valid[0].scheduled_service is True


def test_nearest_cross_cell_tie_break_and_max_distance():
    policy = MatchPolicy(cell_size_degrees=1, maximum_distance_km=250)
    airports = [
        airport("2", "ZZZZ", 0.01, 0.999),
        airport("1", "AAAA", 0.01, 1.001),
        airport("3", "FAR", 2.0, 2.0),
    ]
    grid = build_grid(airports, 1)
    match = nearest_airport(0.01, 1.0, grid, policy)
    assert match.status == "MATCHED"
    assert match.airport.ident == "AAAA"
    assert match.candidates_examined == 3
    limited = nearest_airport(0, 0, grid, replace(policy, maximum_distance_km=10))
    assert limited.status in {"MATCHED", "BEYOND_MAX_DISTANCE"}
    assert nearest_airport(None, 0, grid, policy).status == "INVALID_LOCATION"
    assert nearest_airport(50, 50, grid, policy).status == "NO_CANDIDATE"


def test_dateline_and_polar_candidate_cells():
    policy = MatchPolicy(cell_size_degrees=1, maximum_distance_km=250)
    dateline = airport("1", "DATE", 0, -179.9)
    assert nearest_airport(0, 179.9, build_grid([dateline], 1), policy).airport == dateline
    polar_keys = candidate_cell_keys(89.9, 0, policy)
    assert len(polar_keys) > 300


def test_index_matches_brute_force_and_reduces_candidates():
    airports = [airport(str(i), f"A{i:03}", -20 + i * 0.4, -100 + i * 2) for i in range(100)]
    policy = MatchPolicy(maximum_distance_km=250)
    grid = build_grid(airports, 1)
    point = (airports[20].latitude + 0.01, airports[20].longitude + 0.01)
    indexed = nearest_airport(*point, grid, policy)
    brute, distance = brute_force(*point, airports)
    assert indexed.airport == brute
    assert abs(indexed.distance_km - distance) < 1e-9
    assert indexed.candidates_examined < len(airports)
    result = benchmark([point, (airports[40].latitude, airports[40].longitude)], airports, grid, policy)
    assert result["within_range_accuracy"] == 1
    assert result["average_candidates"] < len(airports)


class FakePublisher:
    def __init__(self):
        self.messages = []
    def publish(self, topic, key, value):
        self.messages.append((topic, key, value))
    def close(self):
        pass


def test_refresh_addition_removal_and_checkpoint_reconstruction(tmp_path: Path):
    source = tmp_path / "airports.csv"
    manifest = tmp_path / "manifest.json"
    settings = ReferenceSettings(
        source, "unused", "reference", "invalid", manifest, MatchPolicy()
    )
    source.write_text(HEADER + row("1", "ONE", "medium_airport", "One", 0, 0), encoding="utf-8")
    first_publisher = FakePublisher()
    first = publish_snapshot(settings, first_publisher)
    assert first["valid_records"] == 1
    cell_messages = [
        json.loads(value) for _, _, value in first_publisher.messages
        if value and json.loads(value).get("operation") == "UPSERT_CELL"
    ]
    restored = {
        item["cell"]: tuple(airport_from_dict(value) for value in item["airports"])
        for item in cell_messages
    }
    assert nearest_airport(0, 0, restored, settings.policy).airport.ident == "ONE"

    source.write_text(HEADER + row("2", "TWO", "medium_airport", "Two", 20, 20), encoding="utf-8")
    second_publisher = FakePublisher()
    second = publish_snapshot(settings, second_publisher)
    assert second["valid_records"] == 1
    assert second["removed_cells"] == 1
    operations = [json.loads(value)["operation"] for _, _, value in second_publisher.messages if value]
    assert "DELETE_CELL" in operations
    assert operations[-1] == "DELETE_CELL"
