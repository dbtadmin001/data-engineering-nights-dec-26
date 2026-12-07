# Load Plan, Capacity Baseline and Reconciliation

## Safety boundary

All load uses the deterministic simulator and local mock weather service.
Neither OpenSky nor Open-Meteo may be targeted. Use a dedicated `load`
environment, topics with a `load.` prefix, a separate consumer group, and an
isolated Iceberg namespace.

Generate deterministic NDJSON:

```powershell
python -m projects.flight_ops_intelligence.load.generator `
  --seed 11 --events-per-second 100 --duration-seconds 300 `
  --aircraft 500 --low-altitude-percent 30 `
  --invalid-percent 1 --duplicate-percent 2 --late-percent 1 `
  --cache-locality-percent 70 --pattern steady `
  --output .state/baseline.ndjson
```

Publish through Redpanda without a live provider:

```powershell
Get-Content .state/baseline.ndjson |
  docker compose exec -T flight-kafka rpk topic produce load.aviation.aircraft.raw
```

Start a mock scenario:

```powershell
$env:MOCK_WEATHER_SCENARIO="slow"
docker compose --profile flight-load up -d --build flight-mock-weather
```

Configure the weather job with
`OPEN_METEO_URL=http://flight-mock-weather:8090/v1/forecast`.

## Scenario matrix

| Scenario | Generator settings | Weather setting | Required evidence |
|---|---|---|---|
| Baseline | 100 EPS, 5 min, 30% low | normal | p50/p95/p99, lag, checkpoints, CPU/RAM, commit/API latency |
| Enrichment heavy | 100 EPS, 5 min, 90% low | normal | async concurrency, cache, call rate, throughput |
| High latency | 100 EPS, 5 min, 90% low | slow | capacity bound, lag, backpressure, bypass flow |
| Burst | 100 EPS, 5× burst | normal | peak lag and catch-up time |
| Duplicate heavy | 100 EPS, 80% duplicate | normal | suppression, state growth, avoided calls |
| Invalid | 100 EPS, 30% invalid | normal | quarantine, valid throughput, log volume |
| Historical query | baseline plus dashboard Playwright loop | normal | API/Trino latency and write impact |

Increase step load from 50 EPS in five-minute stages. Stop when any sustained
condition occurs: lag grows for ten minutes, backpressure exceeds 50%, p95
processing latency exceeds 30 seconds, checkpoint duration reaches 80% of its
interval, error rate exceeds 1%, or host CPU/memory/disk exceeds 85%.

## Capacity record

| Field | Measured value |
|---|---|
| Test date/hardware | Not measured—container registry unavailable |
| Container limits | Not configured; open capacity gap |
| Kafka partitions | Must be captured from deployed topics |
| Flink parallelism | Must be captured from deployed jobs |
| Checkpoint interval | 5–10 seconds by job |
| Async capacity | 64 configured |
| Sustainable rate | Not measured |
| Maximum tested rate | Not measured |
| First bottleneck | Not observed |
| Burst recovery | Not measured |
| Storage growth | Not measured |
| Safe development point | Not established |

The generator itself was locally exercised at 100 EPS × 2 seconds without
external calls; that is a generation test, not a platform throughput result.
No extrapolation is made.

## Reconciliation worksheet

Capture offsets before and after each run and wait until lag and in-flight
requests reach zero:

```text
generated
= invalid/quarantined
+ late/rejected
+ duplicates suppressed
+ unique processed

required unique
= enrichment success
+ enrichment failure

unique valid
= Iceberg enriched records
+ explicitly documented in-flight/checkpoint-boundary records
```

Record source count, topic start/end offsets, each terminal count, final
Iceberg snapshot ID, SQL count, checkpoint ID, and cleanup actions. Any
difference must have an event-ID sample and explanation. Current result:
**not executed; therefore no zero-loss claim is made**.
