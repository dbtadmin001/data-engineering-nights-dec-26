# Iteration 8: Trino catalog and analytical validation

## Architecture

```text
Trino 483
  → flight_lakehouse Iceberg connector
  → Iceberg REST Catalog
  → MinIO-backed Iceberg metadata and Parquet files
  → aviation_analytics security-definer views
```

Trino never scans an arbitrary MinIO path. It discovers tables and snapshots
through the REST Catalog, then reads only files referenced by Iceberg metadata.

## Catalog configuration

The `flight_lakehouse` catalog uses:

```properties
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=${ENV:ICEBERG_REST_URI}
iceberg.rest-catalog.warehouse=${ENV:ICEBERG_WAREHOUSE}
iceberg.security=SYSTEM
fs.s3.enabled=true
s3.endpoint=${ENV:MINIO_ENDPOINT}
s3.region=${ENV:MINIO_REGION}
s3.path-style-access=true
s3.aws-access-key=${ENV:MINIO_ACCESS_KEY}
s3.aws-secret-key=${ENV:MINIO_SECRET_KEY}
```

This is Trino's native S3 filesystem configuration. Legacy `hive.s3.*`
properties are intentionally absent. Credentials are injected at runtime.

## Governed SQL contracts

Source tables remain in `flight_lakehouse.aviation`. Dashboard-facing views are
created in `flight_lakehouse.aviation_analytics`:

- `current_operational_summary`: last-24-hour volume, low-altitude count,
  enrichment and airport-match rates, average/p95 pipeline latency and freshness;
- `recent_enriched_events`: selective operational fields from the last 24 hours;
- `current_demo_alerts`: explicit rule-based demonstration classifications;
- `pipeline_data_quality`: valid, invalid, weather-failure and airport no-match
  evidence from the last 24 hours;
- `enrichment_performance`: hourly 30-day request, retry, cache and latency metrics;
- `historical_airport_analysis`: bounded 90-day airport/date/hour aggregates.

The views use partition-filterable `event_time` predicates and selective
columns. The operational and recent-event views are appropriate for direct
dashboard queries. Historical airport and enrichment aggregates are the first
candidates for later precomputation if volume or concurrency grows.

## Alert limitations

`DEMO_ALERT_RULES_V1` contains:

- `LOW_ALTITUDE_HIGH_WIND`: altitude below 5,000 ft and wind at least 15 m/s;
- `LOW_ALTITUDE_FAR_FROM_AIRPORT`: altitude below 5,000 ft and distance over 100 km;
- `WEATHER_ENRICHMENT_FAILURE`;
- `NO_AIRPORT_MATCH`;
- `STALE_OPERATIONAL_EVENT`: more than ten minutes behind current time.

These classifications are deterministic operational demonstrations, not
certified aviation-safety assessments. An event can produce multiple alert
rows because the classifications are independent.

## Event trace

`10_event_trace.sql.template` uses three positional parameters for the same
event ID. Each source branch applies `WHERE event_id = ?` before `UNION ALL`.
This prevents many-to-many duplicate inflation and allows Trino to push the
selective predicate independently into enriched, quarantine and failure tables.

The future FastAPI query driver must bind the three parameters. It must not
replace the markers using user-provided string interpolation.

Evidence types are:

```text
ENRICHED
QUARANTINE
WEATHER_FAILURE
```

Unavailable lifecycle stages remain null instead of being invented.

## Reconciliation and data-quality limitations

The correctness query requires:

- unique enriched event IDs within the tested window;
- every required weather event to have a controlled terminal status;
- `NOT_REQUIRED` never to be marked required/failure;
- non-null weather statuses;
- controlled airport statuses;
- recent-view time bounds;
- versioned deterministic alert classifications.

Late and duplicate Kafka topics are not persisted by Iteration 6. Their values
are deliberately exposed as null/unavailable in the data-quality view rather
than falsely reported as zero. Persisting these evidence streams is a later
hardening task.

## Security

System file-based access control defines:

- `flight_admin`: catalog/schema ownership and source-table administration;
- `flight_api`: `SELECT` only on `aviation_analytics` views;
- default: no catalog or table access.

Views use `SECURITY DEFINER`, allowing the service identity to query governed
projections without direct source-table access. The service has no MinIO
credentials and no Trino write privileges.

Development Trino uses HTTP and trusts the `X-Trino-User` header. Anyone with
network access can impersonate another username. Production deployment is not
secure until TLS and an authenticator or trusted reverse-proxy identity are
configured and network access is restricted.

## Connectivity, snapshots, and pruning

`30_connectivity_and_pruning.sql` verifies namespaces, tables, evolved columns,
snapshot metadata and referenced MinIO data files. It also runs a distributed
plan for a bounded July 2026 event-time predicate.

Valid pruning evidence must show an Iceberg scan constrained by the lower and
upper `event_time` domain and fewer relevant files/manifests than an unbounded
scan. Merely seeing the predicate in SQL is not sufficient; retain the actual
distributed plan output with the release evidence.

## Startup and verification

Set ignored development secrets, then start the existing pipeline and
lakehouse profiles:

```powershell
$env:MINIO_ACCESS_KEY = "replace-me"
$env:MINIO_SECRET_KEY = "replace-with-a-long-secret"
docker compose --profile flight-integration --profile flight-lakehouse up -d --build
```

`flight-trino-init` creates or replaces the governed views after Trino and the
table provisioner are healthy.

Fast verification:

```powershell
python -m pytest projects/flight_ops_intelligence/tests_iteration8 -q
python -m ruff check projects/flight_ops_intelligence/analytics projects/flight_ops_intelligence/tests_iteration8
python -m compileall -q projects/flight_ops_intelligence/analytics
docker compose --profile flight-integration --profile flight-lakehouse config --quiet
git diff --check
```

Live qualification:

```powershell
$env:RUN_FLIGHT_TRINO_INTEGRATION = "1"
$env:FLIGHT_TEST_EVENT_ID = "deterministic-event-id"
python -m pytest projects/flight_ops_intelligence/tests_integration/test_trino_analytics.py -q
```

The live test requires all correctness rows to report zero failures, retrieves
the known event trace, captures a bounded distributed plan, confirms the API
identity can query a governed view, and confirms it cannot query a source table.

## Troubleshooting

- Missing catalog: inspect `flight-trino` environment and REST Catalog health.
- S3 authorization failure: verify MinIO credentials, endpoint, region and
  path-style access.
- Empty snapshots: confirm the Flink sink completed a checkpoint and committed.
- Missing airport columns: rerun the idempotent table provisioner.
- View bootstrap failure: run the SQL as `flight_admin`, not `flight_api`.
- Slow scans: confirm a bounded `event_time` predicate and inspect `$files`,
  `$manifests`, and the distributed plan.

## Readiness limitation

The repository has executable configuration and validation contracts, but live
Trino/Iceberg/MinIO evidence depends on completing the container pulls that
timed out during Iteration 6. Do not claim snapshot reads, reconciliation or
partition pruning until that integration run succeeds.

Iteration 9 may add a thin read-only FastAPI service over these views and the
parameterized event-trace contract. It is not implemented here.
