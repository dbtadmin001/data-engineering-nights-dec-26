"""Fixture-based pipeline tests, per DATA_SOURCES.md's acceptance criteria:
airborne aircraft, ground aircraft, null-position aircraft (radar gap), and
duplicate (icao24, time_position) observations from overlapping polls.

Requires PySpark + Delta (the `dev` devcontainer service, not `ci`):
  docker compose run --rm dev pytest projects/flight_ops_intelligence/tests -v
"""

from __future__ import annotations

import json
from pathlib import Path

from projects.flight_ops_intelligence.modules.bronze import append_bronze, to_bronze_dataframe
from projects.flight_ops_intelligence.modules.gold import (
    build_activity_snapshot,
    build_altitude_bands,
    build_country_activity,
)
from projects.flight_ops_intelligence.modules.silver import append_silver, transform_states

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "sample_states.json"


def _load_states() -> list[list]:
    return json.loads(FIXTURE_PATH.read_text())["states"]


def test_transform_states_drops_null_position_and_dedupes_exact_repeats(spark):
    states = _load_states()
    bronze = to_bronze_dataframe(spark, states, "test-bbox", "test-run-1")
    silver = transform_states(bronze)
    rows = {row.icao24: row for row in silver.collect()}

    # a1b2c3 has null time_position/longitude/latitude (radar gap) -> dropped.
    assert "a1b2c3" not in rows
    # 3c675a appears twice with identical (icao24, time_position) -> deduped to one row.
    assert silver.count() == 2
    assert "3c675a" in rows
    assert "4b1806" in rows


def test_altitude_band_classification(spark):
    states = _load_states()
    bronze = to_bronze_dataframe(spark, states, "test-bbox", "test-run-2")
    silver = transform_states(bronze)
    rows = {row.icao24: row for row in silver.collect()}

    assert rows["4b1806"].on_ground is True
    assert rows["4b1806"].altitude_band == "ground"
    assert rows["3c675a"].on_ground is False
    assert rows["3c675a"].altitude_band == "high"  # 10972.8m >= 10668m


def test_append_silver_skips_exact_duplicate_on_second_ingest(spark):
    states = _load_states()
    table = "flight_test.silver_pipeline_test"

    bronze = to_bronze_dataframe(spark, states, "test-bbox", "test-run-3")
    silver = transform_states(bronze)
    append_silver(spark, silver, table)
    assert spark.table(table).count() == 2

    # Re-ingest the exact same poll again (simulating an overlapping poll) --
    # must be a true no-op, not a duplicate insert.
    bronze_again = to_bronze_dataframe(spark, states, "test-bbox", "test-run-4")
    silver_again = transform_states(bronze_again)
    append_silver(spark, silver_again, table)
    assert spark.table(table).count() == 2


def test_gold_activity_snapshot_and_rollups(spark):
    states = _load_states()
    bronze = to_bronze_dataframe(spark, states, "test-bbox", "test-run-5")
    silver = transform_states(bronze)
    snapshot = build_activity_snapshot(silver)
    assert snapshot.count() == 2  # one row per distinct icao24

    country_activity = {row.origin_country: row.aircraft_count for row in build_country_activity(snapshot).collect()}
    assert country_activity == {"Germany": 1, "Switzerland": 1}

    altitude_bands = {row.altitude_band: row.aircraft_count for row in build_altitude_bands(snapshot).collect()}
    assert altitude_bands == {"high": 1, "ground": 1}


def test_bronze_is_append_only_across_polls(spark):
    states = _load_states()
    table = "flight_test.bronze_pipeline_test"
    incoming_1 = to_bronze_dataframe(spark, states, "test-bbox", "poll-1")
    append_bronze(spark, incoming_1, table)
    incoming_2 = to_bronze_dataframe(spark, states, "test-bbox", "poll-2")
    result = append_bronze(spark, incoming_2, table)
    assert result["rows_before"] == 4
    assert result["rows_after"] == 8, "Bronze is an immutable append-only log, not deduplicated"
