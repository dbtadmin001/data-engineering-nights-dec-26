"""Opt-in live Iceberg → Trino analytical qualification."""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest

from projects.flight_ops_intelligence.analytics.trino_client import TrinoQueryError, execute


pytestmark = pytest.mark.skipif(
    os.getenv("RUN_FLIGHT_TRINO_INTEGRATION") != "1",
    reason="set RUN_FLIGHT_TRINO_INTEGRATION=1 for live Trino qualification",
)


def test_views_reconcile_trace_prunes_and_service_is_read_only():
    server = os.getenv("TRINO_URL", "http://localhost:18080")
    checks = Path(
        "projects/flight_ops_intelligence/analytics/sql/20_correctness_checks.sql"
    ).read_text(encoding="utf-8").rstrip(";\n")
    result = execute(server, "flight_admin", checks)
    assert result.columns == ("check_name", "failures")
    assert result.rows
    assert all(row[1] == 0 for row in result.rows)

    event_id = os.environ["FLIGHT_TEST_EVENT_ID"]
    assert re.fullmatch(r"[A-Za-z0-9:_-]{1,128}", event_id)
    trace_template = Path(
        "projects/flight_ops_intelligence/analytics/sql/10_event_trace.sql.template"
    ).read_text(encoding="utf-8")
    trace_sql = trace_template.replace("?", f"'{event_id}'").rstrip(";\n")
    trace = execute(server, "flight_admin", trace_sql)
    assert trace.rows
    assert {row[1] for row in trace.rows} & {"ENRICHED", "QUARANTINE", "WEATHER_FAILURE"}

    plan = execute(
        server,
        "flight_admin",
        """EXPLAIN (TYPE DISTRIBUTED)
        SELECT event_id FROM flight_lakehouse.aviation.flight_events_enriched
        WHERE event_time >= TIMESTAMP '2026-07-01 00:00:00 UTC'
          AND event_time < TIMESTAMP '2026-08-01 00:00:00 UTC'""",
    )
    assert "event_time" in "\n".join(str(value) for row in plan.rows for value in row)

    assert execute(
        server, "flight_api",
        "SELECT * FROM flight_lakehouse.aviation_analytics.current_operational_summary",
    ).rows
    with pytest.raises(TrinoQueryError):
        execute(server, "flight_api", "SELECT * FROM flight_lakehouse.aviation.flight_events_enriched")
