# Iteration 1 — Canonical Flight Event Ingestion

## Delivered scope

```text
OpenSky or deterministic simulator
  -> shared Python mapping/validation
  -> canonical JSON event v1
  -> aviation.aircraft.raw
```

Flink, weather enrichment, airport enrichment, Iceberg, MinIO, Trino,
FastAPI, and the dashboard are not implemented in this iteration.
Open-Meteo is credential-free and deferred to Iteration 2 or later.

## Canonical mapping

| Canonical field | OpenSky state-vector source |
|---|---|
| `aircraft_id` | index 0, `icao24` |
| `callsign` | index 1, trimmed |
| `event_time` | index 3, `time_position`, normalized to UTC |
| `longitude` / `latitude` | indexes 5 / 6 |
| `altitude_meters` | index 7, `baro_altitude` |
| `altitude_feet` | `baro_altitude * 3.280839895` |
| `on_ground` | index 8 |
| `velocity_mps` | index 9 |
| `heading_degrees` | index 10, `true_track` |
| `source_metadata` | origin country, last contact, geometric altitude, position source, raw fingerprint |

Missing optional values remain `null`. Missing aircraft ID, source position
time, or coordinates produces an explicit invalid-source-record result.

## Event identity

`event_id` is SHA-256 over schema version, normalized aircraft ID,
event time, and a stable SHA-256 fingerprint of the raw state vector.
Receiving the same observation twice produces the same ID, enabling later
Flink deduplication. The generic identity function supports a missing event
timestamp by substituting the source fingerprint, but OpenSky mapping
quarantines missing `time_position` in Iteration 1 because it cannot form a
valid aircraft-position event.

## Local Kafka

The Compose service is profile-scoped and does not alter existing CI:

```bash
docker compose --profile flight-integration up -d flight-kafka
python -m pip install -r projects/flight_ops_intelligence/requirements-ingestion.txt
```

Create or inspect the topic:

```bash
docker compose exec flight-kafka rpk topic create aviation.aircraft.raw -X brokers=localhost:9092
docker compose exec flight-kafka rpk topic consume aviation.aircraft.raw -X brokers=localhost:9092
```

Redpanda is used only as a Kafka-API-compatible local test dependency. The
producer uses standard Kafka configuration and targets the existing
on-premises Kafka bootstrap servers in deployed environments.

## Run the simulator

PowerShell:

```powershell
$env:FLIGHT_SOURCE = "simulator"
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:19092"
python -m projects.flight_ops_intelligence.modules.producer
```

Configuration is documented in `.env.example`. The simulator supports seed,
count, interval, geographic bounds, invalid percentage, duplicate
percentage, and low-altitude percentage. Its fixed initial timestamp makes
the same seed/configuration repeatable.

## Run OpenSky

Set credentials in the process environment or secret manager, never Git:

```powershell
$env:FLIGHT_SOURCE = "opensky"
$env:OPENSKY_CLIENT_ID = "<secret>"
$env:OPENSKY_CLIENT_SECRET = "<secret>"
python -m projects.flight_ops_intelligence.modules.producer
```

Credentials are optional, allowing anonymous current-state access. OAuth2
tokens are cached and proactively refreshed. HTTP 408, 429, and 5xx errors
are retried with bounded exponential backoff. Other 4xx responses are not
retried indiscriminately. SIGINT/SIGTERM stops polling and flushes Kafka.
Automated tests never call OpenSky.

## Kafka contract

- Topic: configurable, default `aviation.aircraft.raw`
- Key: UTF-8 `aircraft_id`, preserving per-aircraft partition ordering
- Value: UTF-8 canonical JSON v1
- Producer: `acks=all`, idempotence enabled, bounded retries and delivery timeout
- Invalid source observations: logged and counted; an invalid topic is deferred
- Retention and partition count: owned by the on-prem Kafka platform, not hardcoded by the application

## Verification

Fast tests:

```bash
pytest projects/flight_ops_intelligence/tests_iteration1 -q
ruff check projects/flight_ops_intelligence/modules projects/flight_ops_intelligence/tests_iteration1
```

Kafka integration:

```powershell
docker compose --profile flight-integration up -d flight-kafka
$env:FLIGHT_KAFKA_INTEGRATION = "1"
pytest projects/flight_ops_intelligence/tests_integration/test_kafka_ingestion.py -q
docker compose --profile flight-integration down
```

## Known limitations

- Topic provisioning and the production Kafka cluster are platform-owned and
  not present in this repository.
- Invalid observations are counted/logged but not yet published to
  `aviation.aircraft.invalid`.
- Structured logging is JSON-line compatible but not yet backed by a metrics
  exporter.
- `credentials.json` is supported only as a manually managed local artifact;
  the producer intentionally reads secrets from environment variables.
- Airport and runway CSV files are not used in Iteration 1.
