# Iteration 2 — Flink Validation and Quarantine

## Delivered boundary

```text
aviation.aircraft.raw
  -> Apache Flink / Kafka metadata-aware source
  -> deserialization
  -> canonical schema and technical field validation
  -> normalization
  -> aviation.aircraft.valid OR aviation.aircraft.invalid
```

This iteration does not add watermarks, stateful deduplication, low-altitude
routing, weather calls, airport matching, Iceberg, Trino, FastAPI, or a
dashboard.

## Structure

- `flink/job.py`: PyFlink Table/Kafka topology and checkpoint baseline.
- `flink/settings.py`: externalized environment configuration.
- `flink/validation.py`: pure deserialization, validation, normalization,
  failure taxonomy, and routing.
- `flink/models.py`: Kafka metadata and quarantine contracts.
- `flink/metrics.py`: stable metric names for later dashboards.

The Kafka Table connector is used because it exposes source topic, partition,
and offset as metadata. A single dynamic Kafka sink routes to the valid or
quarantine topic, avoiding two consumers competing under one group.

## Validation

- JSON must be a single object.
- Unknown fields and missing required fields are rejected.
- Only canonical schema version 1 is supported.
- Event ID and aircraft ID must be non-empty.
- Event type and source use the Iteration 1 canonical rules.
- Timestamps must be timezone-aware and normalize to UTC.
- Coordinates must be numeric and within WGS84 bounds.
- Altitude, velocity, and heading must be numeric when present.
- Velocity cannot be negative.
- Heading remains in `[0, 360)`.
- Altitude meters/feet must both be present or both null.
- Feet must equal meters × `3.280839895` within 0.5 feet.
- Low altitude is valid; it is not a technical failure.

Failure categories distinguish `DESERIALIZATION_FAILURE`, `SCHEMA_FAILURE`,
and `FIELD_VALIDATION_FAILURE`. `BUSINESS_RULE_FAILURE` is reserved for a
later iteration.

## Normalization

- UTC timestamps use ISO-8601 `Z`.
- Aircraft IDs and source names are lowercase.
- Callsigns are trimmed and empty callsigns become null.
- Coordinates are emitted as floating-point numbers.
- Canonical values are not otherwise silently altered.
- `processing_metadata` records processing time, validation version,
  pipeline version, environment, and `VALID` status.

## Quarantine

Quarantine records retain the raw payload up to 64 KiB and Kafka topic,
partition, offset, and receipt time. Recoverable event/aircraft IDs are
included. Error messages are capped at 1,000 characters. Secrets are not
part of the canonical payload and must never be published to the raw topic.

## Checkpoints and delivery

Checkpoint interval, timeout, minimum pause, concurrency, tolerable failures,
and filesystem URI are externalized. The job requests exactly-once Flink
checkpoints, but the Iteration 2 Kafka sink is deliberately configured as
**at least once**.

Offsets are committed as part of successful checkpoints. On restart, Flink
resumes from the latest usable checkpoint; without one, the configured Kafka
startup mode applies. A failure after producing an output but before a
checkpoint completes can duplicate valid or quarantine output. Downstream
consumers must use `event_id` or source topic/partition/offset until a later
iteration demonstrates end-to-end exactly-once behavior.

For production, `FLINK_CHECKPOINT_STORAGE` must be shared and durable across
JobManager and TaskManager hosts. The local file URI is development-only.

## Run locally

Install:

```bash
python -m pip install -r projects/flight_ops_intelligence/requirements-ingestion.txt
python -m pip install -r projects/flight_ops_intelligence/requirements-flink.txt
```

Download the Flink 1.20 Kafka SQL connector from Apache Maven and set its
absolute file URI:

```powershell
$env:FLINK_KAFKA_CONNECTOR_JAR = "file:///C:/path/flink-sql-connector-kafka-3.3.0-1.20.jar"
```

Start Kafka and create topics:

```bash
docker compose --profile flight-integration up -d flight-kafka
docker compose exec flight-kafka rpk topic create aviation.aircraft.raw aviation.aircraft.valid aviation.aircraft.invalid -X brokers=localhost:9092
```

Start Flink validation, then run the Iteration 1 producer:

```powershell
python -m projects.flight_ops_intelligence.flink.job
$env:FLIGHT_SOURCE = "simulator"
python -m projects.flight_ops_intelligence.modules.producer
```

Inspect:

```bash
docker compose exec flight-kafka rpk topic consume aviation.aircraft.valid -X brokers=localhost:9092
docker compose exec flight-kafka rpk topic consume aviation.aircraft.invalid -X brokers=localhost:9092
```

## Tests

```bash
pytest projects/flight_ops_intelligence/tests_iteration2 -q
ruff check projects/flight_ops_intelligence/flink projects/flight_ops_intelligence/tests_iteration2
```

The focused integration test is opt-in and uses unique topics:

```powershell
$env:FLIGHT_FLINK_INTEGRATION = "1"
pytest projects/flight_ops_intelligence/tests_integration/test_flink_validation.py -q
```

## Troubleshooting

- `Could not find any factory for identifier 'kafka'`: connector JAR is
  absent or does not match Flink 1.20.
- No output: verify broker advertisements, topic names, consumer group, and
  startup mode.
- Checkpoints fail: all Flink workers must be able to write the configured
  checkpoint URI.
- Python worker fails: ensure Python 3.8–3.11 is available consistently on
  client and workers.

## Current limitations

- No production Flink cluster deployment or HA configuration is present.
- Kafka authentication options are not added because the existing local and
  on-prem repository configuration does not define a security protocol.
- Metrics have stable names and Kafka/Flink expose connector/operator metrics,
  but no Prometheus reporter is installed.
- Quarantine is at least once and may contain duplicates after recovery.
- No event-time logic or stateful operators exist yet.

## Verification status

The pure validation/normalization suite, lint, compilation, Compose
configuration, and whitespace checks pass. The Kafka-to-Flink integration
test is implemented but was not completed on the initial Windows workstation:
PyFlink 1.20.3 has no Windows wheel and its source installation did not finish,
while the reproducible Linux image build stalled fetching/building the same
runtime dependencies. Do not treat the Flink runtime topology as proven until
the documented opt-in integration test passes in a Linux CI runner or the
on-premises build environment.
