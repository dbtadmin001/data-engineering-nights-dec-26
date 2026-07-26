# Flight Ops Intelligence

**Real-time flight position monitoring from the OpenSky Network public feed (anonymous access)**

## Overview

Polls OpenSky's public `states/all` endpoint for a configured bounding box,
classifies each aircraft into a standard aviation altitude band, and
maintains a current-position snapshot plus country/altitude rollups.

See `REQUIREMENTS.md`, `DATA_SOURCES.md`, and `DATA_CONTRACTS.md` for the
full scope — including the documented decision to build anonymous-only for
now (no OpenSky OAuth2 credentials available; the authenticated path
covering flight history/arrivals/departures/tracks is explicitly deferred,
not attempted unverified).

## Structure

```
config/         Project configuration (data sources, environments)
contracts/      Data contracts and schema definitions
entry_points/   python_wheel_task entry points live in modules/medallion_job.py
modules/        Business logic: sources.py (OpenSky client), bronze.py, silver.py, gold.py
tests/          Fixture-based tests (airborne/ground/null-position/duplicate observations)
```

## Data Sources

* **OpenSky `states/all`** — no authentication, public. Default bounding box is the
  Central Europe / Switzerland example from OpenSky's own docs
  (`lamin=45.8389, lomin=5.9962, lamax=47.8229, lomax=10.5226`).

## Medallion Architecture

### Bronze Layer
* `bronze_flight_states` — raw state vector arrays, append-only immutable log

### Silver Layer
* `silver_flight_states` — typed position reports, deduplicated on `(icao24, time_position)`; a position report is a point-in-time observation, so history accumulates rather than being overwritten

### Gold Layer
* `gold_flight_activity_snapshot` — most recent known position per aircraft currently in view
* `gold_country_activity` — aircraft counts by registered country of origin
* `gold_altitude_bands` — aircraft counts by standard aviation altitude band (ground/low/cruise/high/unknown)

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
docker compose run --rm dev pytest projects/flight_ops_intelligence/tests -v
```

## Explicitly out of scope for this build

See `REQUIREMENTS.md`: OAuth2-authenticated endpoints (flight history,
arrivals/departures, tracks), Fabric/AWS deployment, a dashboard notebook,
and any automated polling schedule.
