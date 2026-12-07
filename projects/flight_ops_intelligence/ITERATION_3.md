# Iteration 3 — Event Time, Watermarks, and Stateful Deduplication

## Scope

```text
aviation.aircraft.valid
  -> canonical event-time assignment
  -> bounded-out-of-orderness watermarks
  -> temporal classification
  -> event_id keyed managed state with TTL
  -> aviation.aircraft.unique
     aviation.aircraft.late
     aviation.aircraft.duplicates
```

Low-altitude routing, Open-Meteo, airport matching, Iceberg, Trino, FastAPI,
and the dashboard remain deferred.

## Event-time policy

`event_time` is the only normal event timestamp. Neither `ingested_at` nor
processing time replaces a valid canonical timestamp. Temporally unusable
records receive a processing-time timestamp only so Flink can carry them to
the late output; the fallback is marked with `MISSING_EVENT_TIME`,
`MALFORMED_EVENT_TIME`, or `MALFORMED_VALID_EVENT`.

Defaults:

- Maximum out-of-order delay: 30 seconds.
- Idle Kafka partition timeout: 60 seconds.
- Maximum event age: 1 hour.
- Maximum future clock skew: 60 seconds.
- Deduplication TTL: 24 hours.

A watermark approximates the greatest observed event timestamp minus the
configured out-of-order delay. Events newer than the watermark continue.
Events behind the watermark are `LATE`. An event newer than the watermark but
behind the approximate maximum is `OUT_OF_ORDER_ACCEPTED`. Idle-partition
detection prevents a quiet Kafka partition from holding the global watermark
back indefinitely.

`STALE` is evaluated against processing time and maximum event age.
`FUTURE_DATED` exceeds processing time plus permitted clock skew. All three
rejected classifications are written to `aviation.aircraft.late`; none are
silently discarded.

## Deduplication

The stream is keyed by the deterministic canonical `event_id`. A Flink
`ValueState` stores first-seen processing time. Flink State TTL expires the
entry after the configured duration:

- Duplicate inside TTL: suppressed from the unique stream.
- Duplicate audit enabled: written to `aviation.aircraft.duplicates`.
- Duplicate audit disabled: still counted.
- Duplicate after TTL: may become unique again.

The default `hashmap` backend is suitable for development. Production may
select `rocksdb` after its native dependency and checkpoint behavior are
validated. No process-global set, Redis, or external deduplication store is
used.

## Checkpoint and recovery

Managed state and Kafka offsets participate in Flink checkpoints. Checkpoint
storage uses the same externalized configuration introduced in Iteration 2.
The opt-in integration test waits for a checkpoint, restarts the event-time
service, replays an event, and expects duplicate evidence after restoration.

This repository does not claim recovery correctness until that test passes in
a working Linux/on-prem PyFlink environment. The first workstation could not
complete the PyFlink runtime image build; see `ITERATION_2.md`.

## Metrics

The keyed process operator registers counters for:

- on-time events;
- accepted out-of-order events;
- late events;
- stale events;
- future-dated events;
- duplicate events;
- unique events.

Metric contract names also reserve deduplication state size, watermark lag,
and event-time processing delay. Exact state-size and latency gauges remain
unimplemented because they require a verified runtime reporter and bounded
aggregation design.

## Run

```bash
docker compose --profile flight-integration up -d --build flight-kafka flight-flink-validator flight-flink-event-time
docker compose exec flight-kafka rpk topic create aviation.aircraft.raw aviation.aircraft.valid aviation.aircraft.invalid aviation.aircraft.unique aviation.aircraft.late aviation.aircraft.duplicates -X brokers=localhost:9092
```

Inspect:

```bash
docker compose exec flight-kafka rpk topic consume aviation.aircraft.unique -X brokers=localhost:9092
docker compose exec flight-kafka rpk topic consume aviation.aircraft.late -X brokers=localhost:9092
docker compose exec flight-kafka rpk topic consume aviation.aircraft.duplicates -X brokers=localhost:9092
```

Fast verification:

```bash
pytest projects/flight_ops_intelligence/tests_iteration3 -q
ruff check projects/flight_ops_intelligence/flink projects/flight_ops_intelligence/tests_iteration3
```

Runtime and restart verification:

```powershell
$env:FLIGHT_FLINK_EVENT_TIME_INTEGRATION = "1"
pytest projects/flight_ops_intelligence/tests_integration/test_flink_event_time.py -q
```

## Known limitations

- The Kafka DataStream source uses value-only deserialization, so duplicate
  audit records do not currently carry Kafka partition and offset.
- Detailed duplicate output can be disabled, but topic configuration remains.
- TTL cleanup is lazy; expired values are never returned, while physical
  cleanup timing depends on the selected backend.
- End-to-end output remains at least once and audit topics may contain
  duplicates around failures.
- Recovery, TTL expiry, and watermark behavior remain unproven until the
  opt-in runtime tests pass.
