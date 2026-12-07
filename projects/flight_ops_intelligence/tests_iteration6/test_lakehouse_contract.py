from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest

from projects.flight_ops_intelligence.lakehouse.schemas import ENRICHED_FIELDS, TABLE_FIELDS, Field
from projects.flight_ops_intelligence.lakehouse.settings import LakehouseSettings
from projects.flight_ops_intelligence.modules.settings import ConfigurationError


ROOT = Path(__file__).parents[1]
SQL = (ROOT / "lakehouse/sql/stream_to_iceberg.sql.template").read_text(encoding="utf-8")


def valid_settings(**changes):
    base = LakehouseSettings(
        catalog_uri="http://catalog:8181",
        warehouse="s3://flight-lakehouse/",
        s3_endpoint="http://minio:9000",
        s3_access_key="test-access",
        s3_secret_key="test-secret",
        s3_region="us-east-1",
        s3_path_style_access=True,
        namespace="aviation",
        enriched_table="flight_events_enriched",
        quarantine_table="flight_events_quarantine",
        failure_table="flight_enrichment_failures",
        target_file_size_bytes=134217728,
        distribution_mode="hash",
    )
    return replace(base, **changes)


def test_settings_validate_storage_and_write_controls():
    assert valid_settings().s3_path_style_access is True
    with pytest.raises(ConfigurationError):
        valid_settings(warehouse="/local/path")
    with pytest.raises(ConfigurationError):
        valid_settings(distribution_mode="random")
    with pytest.raises(ConfigurationError):
        valid_settings(s3_secret_key="")


def test_explicit_tables_and_required_fields():
    assert set(TABLE_FIELDS) == {
        "flight_events_enriched",
        "flight_events_quarantine",
        "flight_enrichment_failures",
    }
    names = {field.name for field in ENRICHED_FIELDS}
    assert {
        "event_id", "event_time", "altitude_feet", "rule_id",
        "weather_enrichment_status", "nearest_airport_id",
        "pipeline_version", "schema_version", "environment",
    } <= names
    assert len(names) == len(ENRICHED_FIELDS)


def test_additive_schema_evolution_preserves_existing_ids():
    evolved = ENRICHED_FIELDS + (Field(max(field.field_id for field in ENRICHED_FIELDS) + 1, "future_optional_field", "string"),)
    assert evolved[:-1] == ENRICHED_FIELDS
    assert evolved[-1].required is False
    assert len({field.field_id for field in evolved}) == len(evolved)


def test_sql_recombines_all_three_iteration_streams_into_catalog_tables():
    for topic_variable in (
        "$KAFKA_ENRICHED_TOPIC",
        "$KAFKA_INVALID_TOPIC",
        "$KAFKA_ENRICHMENT_FAILURE_TOPIC",
    ):
        assert topic_variable in SQL
    assert SQL.count("INSERT INTO flight_lakehouse.") == 3
    assert "EXECUTE STATEMENT SET" in SQL
    assert "'execution.checkpointing.mode' = 'EXACTLY_ONCE'" in SQL
    assert "s3.path-style-access" in SQL
    assert "CREATE CATALOG flight_lakehouse" in SQL


def test_no_credentials_or_cloud_catalogs_are_embedded():
    lowered = SQL.lower()
    assert "glue" not in lowered
    assert "azure" not in lowered
    assert "unity" not in lowered
    assert "$minio_access_key" in lowered
    assert "$minio_secret_key" in lowered
