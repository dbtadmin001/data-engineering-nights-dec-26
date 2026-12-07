"""Opt-in live catalog verification; requires the flight-lakehouse profile."""

from __future__ import annotations

import os

import pytest

from projects.flight_ops_intelligence.lakehouse.provision import catalog_properties
from projects.flight_ops_intelligence.lakehouse.settings import LakehouseSettings
from projects.flight_ops_intelligence.lakehouse.verify import collect_evidence


pytestmark = pytest.mark.skipif(
    os.getenv("RUN_FLIGHT_LAKEHOUSE_INTEGRATION") != "1",
    reason="set RUN_FLIGHT_LAKEHOUSE_INTEGRATION=1 for live Iceberg/MinIO verification",
)


def test_tables_have_snapshots_and_unique_test_event():
    from pyiceberg.catalog import load_catalog

    settings = LakehouseSettings.from_environment()
    evidence = collect_evidence(settings)
    assert set(evidence["tables"]) == {
        settings.enriched_table,
        settings.quarantine_table,
        settings.failure_table,
    }
    assert all(table["snapshot_id"] is not None for table in evidence["tables"].values())

    expected_event_id = os.environ["FLIGHT_TEST_EVENT_ID"]
    catalog = load_catalog("flight_lakehouse", **catalog_properties(settings))
    enriched = catalog.load_table((settings.namespace, settings.enriched_table))
    rows = enriched.scan(
        row_filter=f"event_id == '{expected_event_id}'",
        selected_fields=("event_id", "weather_enrichment_status"),
    ).to_arrow()
    assert rows.num_rows == 1
    assert rows.column("weather_enrichment_status")[0].as_py() in {"SUCCESS", "NOT_REQUIRED", "RETRY_EXHAUSTED"}
