# Flight Ops Intelligence

**On-premises flight-event ingestion plus the existing Databricks medallion implementation**

## Overview

Iteration 1 adds an on-premises ingestion path that converts OpenSky or
deterministic simulator observations into canonical JSON events and publishes
them to Kafka. See `ITERATION_1.md` for commands, contracts, configuration,
tests, and current limitations.

Iteration 2 adds the first PyFlink job, consuming raw Kafka events and routing
normalized valid records or classified quarantine records. See
`ITERATION_2.md`.

Iteration 3 adds canonical event time, bounded-out-of-orderness watermarks,
late/stale/future routing, and managed-state deduplication. See
`ITERATION_3.md`.

Iteration 4 adds the explainable, configurable low-altitude enrichment gate
without calling a weather provider. See `ITERATION_4.md`.

Iteration 5 adds bounded asynchronous Open-Meteo enrichment. Iteration 6 adds
checkpoint-aware persistence through the Iceberg REST Catalog into MinIO. See
`ITERATION_5.md` and `ITERATION_6.md`.

Iteration 7 independently versions OurAirports reference data and adds
broadcast-state grid/Haversine nearest-airport enrichment before Iceberg
persistence. See `ITERATION_7.md`.

Iteration 8 configures Trino over the Iceberg REST Catalog and provides governed
dashboard-ready SQL contracts. See `ITERATION_8.md`.

Iteration 9 adds a read-only FastAPI service over those governed Trino views,
including bounded operational queries and event evidence traces. See
`ITERATION_9.md`.

Iteration 10 adds the on-premises React/TypeScript operational dashboard,
served by Nginx and consuming FastAPI exclusively. See `ITERATION_10.md`.

Iteration 11 adds centralized engineering observability plus deterministic load,
mock-provider, failure-drill, reconciliation, replay, and runbook assets. Its
live capacity and recovery evidence remains pending. See `ITERATION_11.md`.

Iteration 12 adds the final on-premises ownership, security, deployment,
versioning, backup/recovery and readiness package. It explicitly records the
remaining evidence blockers. See `ITERATION_12.md`.

The earlier Spark/Delta and Databricks path remains present. The on-premises
streaming path is environment-separated and does not replace that adapter.

For a single implementation-grounded walkthrough of the complete on-premises
path, including Kafka/Flink timing semantics, Trino queries, Iceberg
incremental writes, and the materialized-view option, see
[`END_TO_END_TUTORIAL.md`](END_TO_END_TUTORIAL.md).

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
