# Seismic Risk Monitor

**Real-time seismic risk monitoring from the USGS Earthquake Hazards Program public feed**

## Overview

Polls the USGS public earthquake GeoJSON feed, classifies each event into a
risk tier using USGS's own published magnitude bands, and maintains a
current-state view of ongoing seismic activity — correctly handling that
USGS revises events (magnitude, location) as more station data arrives.

See `REQUIREMENTS.md`, `DATA_SOURCES.md`, and `DATA_CONTRACTS.md` for the
full scope this was built against (drafted and signed off before any code
was written, mirroring how `chess_grandmaster`'s title tracker was scoped).

## Structure

```
config/         Project configuration (data sources, environments)
contracts/      Data contracts and schema definitions
entry_points/   python_wheel_task entry points live in modules/medallion_job.py
modules/        Business logic: sources.py (USGS client), bronze.py, silver.py, gold.py
tests/          Fixture-based tests (normal/revised/tsunami/malformed events)
```

## Data Sources

* **USGS Earthquake GeoJSON feed** (`all_day.geojson`) — no authentication, public government API.

## Medallion Architecture

### Bronze Layer
* `bronze_seismic_events` — raw GeoJSON features, append-only immutable log

### Silver Layer
* `silver_seismic_events` — typed, MERGE-upserted current event state (keyed on `event_id`, replaced on newer `updated_time`)

### Gold Layer
* `gold_seismic_activity_daily` — event counts and magnitude stats by day and risk tier
* `gold_high_risk_events` — standing watch list (moderate+ risk tier, or tsunami/alert flagged)
* `gold_regional_summary` — event counts and max magnitude by coarse region

## Deployment

### Databricks (Primary Platform)

```bash
databricks bundle validate --profile db-blueprints-dev
databricks bundle deploy -t dev
```

Job tasks: `source_connectivity` → `bronze_ingestion` → `silver_transform` →
`gold_publish` → `medallion_sql_validation`.

## Testing

```bash
# Real Spark + Delta required — run inside the dev devcontainer, not ci
docker compose run --rm dev pytest projects/seismic_risk_monitor/tests -v
```

## Explicitly out of scope for this build

See `REQUIREMENTS.md`'s "Explicitly out of scope" section: no Fabric/AWS
deployment yet, no dashboard yet, no historical backfill beyond the rolling
daily feed, and no automated schedule/trigger (deploy-and-manually-trigger,
matching every other project in this repo today — adding a cron schedule is
a real ongoing-cost decision, not made here).
