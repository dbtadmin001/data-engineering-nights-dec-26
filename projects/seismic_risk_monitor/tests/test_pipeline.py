"""Fixture-based pipeline tests, per DATA_SOURCES.md's acceptance criteria:
normal event, revised event (same id, later updated, changed mag),
tsunami-flagged event, malformed/missing-field event.

Requires PySpark + Delta (the `dev` devcontainer service, not `ci`):
  docker compose run --rm dev pytest projects/seismic_risk_monitor/tests -v
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

from projects.seismic_risk_monitor.modules.bronze import append_bronze, to_bronze_dataframe
from projects.seismic_risk_monitor.modules.gold import build_high_risk_events, build_regional_summary
from projects.seismic_risk_monitor.modules.silver import merge_silver, transform_events

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "sample_events.geojson"


def _load_features() -> list[dict]:
    return json.loads(FIXTURE_PATH.read_text())["features"]


def test_transform_events_drops_malformed_and_classifies_risk_tier(spark):
    features = _load_features()
    bronze = to_bronze_dataframe(spark, features, "fixture", "test-run-1")
    silver = transform_events(bronze)
    rows = {row.event_id: row for row in silver.collect()}

    # fx0003malformed has no mag/time and must be dropped, not crash or pass through.
    assert "fx0003malformed" not in rows
    assert len(rows) == 3

    assert rows["fx0000normal"].risk_tier == "minor"
    assert rows["fx0001revisable"].risk_tier == "moderate"
    assert rows["fx0002tsunami"].risk_tier == "major"
    assert rows["fx0002tsunami"].tsunami_flag is True


def test_merge_silver_replaces_on_revision_not_duplicate(spark):
    features = _load_features()
    table = "seismic_test.silver_pipeline_test"

    bronze = to_bronze_dataframe(spark, features, "fixture", "test-run-2")
    silver = transform_events(bronze)
    merge_silver(spark, silver, table)
    assert spark.table(table).count() == 3

    # Revise fx0001revisable: bump magnitude and updated (+1h) -- the
    # documented "same id, later updated, changed mag" acceptance case.
    revised = copy.deepcopy(features[1])
    assert revised["id"] == "fx0001revisable"
    original_mag = revised["properties"]["mag"]
    revised["properties"]["mag"] = original_mag + 0.9
    revised["properties"]["updated"] += 1000 * 3600

    revised_bronze = to_bronze_dataframe(spark, [revised], "fixture", "test-run-3")
    revised_silver = transform_events(revised_bronze)
    merge_silver(spark, revised_silver, table)

    result = spark.table(table)
    assert result.count() == 3, "revision must replace, not duplicate, the existing row"
    revised_row = result.filter("event_id = 'fx0001revisable'").collect()[0]
    assert abs(revised_row.magnitude - (original_mag + 0.9)) < 1e-6

    # A stale re-poll of the ORIGINAL (older updated_time) must be a no-op.
    stale_bronze = to_bronze_dataframe(spark, [features[1]], "fixture", "test-run-4")
    stale_silver = transform_events(stale_bronze)
    merge_silver(spark, stale_silver, table)
    unchanged_row = spark.table(table).filter("event_id = 'fx0001revisable'").collect()[0]
    assert abs(unchanged_row.magnitude - (original_mag + 0.9)) < 1e-6, (
        "a stale (older updated_time) re-poll must not overwrite a newer revision"
    )


def test_bronze_is_append_only_across_polls(spark):
    features = _load_features()
    table = "seismic_test.bronze_pipeline_test"
    incoming_1 = to_bronze_dataframe(spark, features, "fixture", "poll-1")
    append_bronze(spark, incoming_1, table)
    incoming_2 = to_bronze_dataframe(spark, features, "fixture", "poll-2")
    result = append_bronze(spark, incoming_2, table)
    assert result["rows_before"] == 4
    assert result["rows_after"] == 8, "Bronze is an immutable append-only log, not deduplicated"


def test_high_risk_events_includes_tsunami_and_moderate_excludes_minor(spark):
    features = _load_features()
    bronze = to_bronze_dataframe(spark, features, "fixture", "test-run-5")
    silver = transform_events(bronze)
    high_risk_ids = {row.event_id for row in build_high_risk_events(silver).collect()}

    assert "fx0002tsunami" in high_risk_ids  # tsunami=1 and alert set
    assert "fx0001revisable" in high_risk_ids  # magnitude 5.2 -> moderate
    assert "fx0000normal" not in high_risk_ids  # magnitude 2.4 -> minor


def test_regional_summary_parses_place_text(spark):
    features = _load_features()
    bronze = to_bronze_dataframe(spark, features, "fixture", "test-run-6")
    silver = transform_events(bronze)
    regions = {row.region for row in build_regional_summary(silver).collect()}

    assert "California" in regions
    assert "Alaska" in regions
    assert "Japan" in regions
