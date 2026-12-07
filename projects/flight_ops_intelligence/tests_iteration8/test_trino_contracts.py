from __future__ import annotations

import json
from pathlib import Path


ROOT = Path(__file__).parents[1]
SQL_DIR = ROOT / "analytics/sql"
VIEWS = (SQL_DIR / "00_views.sql").read_text(encoding="utf-8")
TRACE = (SQL_DIR / "10_event_trace.sql.template").read_text(encoding="utf-8")
CHECKS = (SQL_DIR / "20_correctness_checks.sql").read_text(encoding="utf-8")
PRUNING = (SQL_DIR / "30_connectivity_and_pruning.sql").read_text(encoding="utf-8")
TRINO = Path(__file__).parents[3] / "platforms/onprem/docker/flight-trino/etc"


def test_catalog_uses_rest_and_native_minio_s3_without_embedded_secrets():
    catalog = (TRINO / "catalog/flight_lakehouse.properties").read_text(encoding="utf-8")
    assert "iceberg.catalog.type=rest" in catalog
    assert "iceberg.rest-catalog.uri=${ENV:ICEBERG_REST_URI}" in catalog
    assert "fs.s3.enabled=true" in catalog
    assert "s3.path-style-access=true" in catalog
    assert "s3.endpoint=${ENV:MINIO_ENDPOINT}" in catalog
    assert "s3.aws-access-key=${ENV:MINIO_ACCESS_KEY}" in catalog
    assert "hive.s3." not in catalog
    assert "glue" not in catalog.lower()
    assert "azure" not in catalog.lower()


def test_all_dashboard_views_are_governed_bounded_and_security_definer():
    names = {
        "current_operational_summary",
        "recent_enriched_events",
        "current_demo_alerts",
        "pipeline_data_quality",
        "enrichment_performance",
        "historical_airport_analysis",
        "event_evidence",
    }
    for name in names:
        declaration = f"flight_lakehouse.aviation_analytics.{name}"
        assert declaration in VIEWS
    assert VIEWS.count("SECURITY DEFINER") == len(names)
    assert "INTERVAL '24' HOUR" in VIEWS
    assert "INTERVAL '30' DAY" in VIEWS
    assert "INTERVAL '90' DAY" in VIEWS
    assert "DEMO_ALERT_RULES_V1" in VIEWS


def test_status_reconciliation_and_not_required_semantics_are_explicit():
    assert "required_status_reconciliation" in CHECKS
    assert "not_required_counted_as_failure" in CHECKS
    assert "weather_enrichment_status = 'NOT_REQUIRED'" in CHECKS
    assert "weather_enrichment_required" in CHECKS
    assert "null_weather_status" in CHECKS
    assert "invalid_airport_status" in CHECKS


def test_event_trace_filters_every_branch_before_union():
    assert TRACE.count("WHERE event_id = ?") == 3
    assert TRACE.count("UNION ALL") == 2
    assert "'ENRICHED' AS evidence_type" in TRACE
    assert "'QUARANTINE'" in TRACE
    assert "'WEATHER_FAILURE'" in TRACE
    assert "ORDER BY evidence_time, evidence_type" in TRACE


def test_partition_pruning_contract_uses_bounded_event_time_predicate():
    assert "EXPLAIN (TYPE DISTRIBUTED)" in PRUNING
    assert "event_time >=" in PRUNING
    assert "event_time <" in PRUNING
    assert '"flight_events_enriched$snapshots"' in PRUNING
    assert '"flight_events_enriched$files"' in PRUNING


def test_service_identity_can_select_only_governed_views():
    rules = json.loads((TRINO / "access-rules.json").read_text(encoding="utf-8"))
    service_rules = [rule for rule in rules["tables"] if rule.get("user") == "flight_api"]
    assert service_rules == [
        {
            "user": "flight_api",
            "catalog": "flight_lakehouse",
            "schema": "aviation_analytics",
            "table": ".*",
            "privileges": ["SELECT"],
        }
    ]
    assert rules["tables"][-1]["privileges"] == []
