# Iteration 5: asynchronous Open-Meteo enrichment

## Architecture and compatibility

Iteration 5 consumes both Iteration 4 outputs. `enrichment_required` records enter
native PyFlink async I/O; `enrichment_not_required` records use the same operator
but return immediately without an HTTP call. Both paths are emitted to
`aviation.aircraft.enriched`. Non-success evidence is additionally emitted to
`aviation.aircraft.enrichment_failures`.

The runtime is upgraded from Flink 1.20.3 to 2.2.1 because Python DataStream
`AsyncFunction`/`AsyncDataStream` support was introduced in Flink 2.2. The Kafka
SQL connector is correspondingly upgraded to `5.0.0-2.2`. Iterations 2–4 retain
their topic and event contracts.

`unordered_wait` is deliberate: upstream event-time processing already defines
temporal semantics, while ordered completion would let one slow HTTP call block
later results. The operator has capacity 64; each subtask's HTTP client has a
32-connection semaphore/pool and a default 10 requests/second limiter. Total
provider load therefore depends on Flink parallelism and must be budgeted as:
`parallelism × requests-per-second`.

## Provider policy

Open-Meteo is credential-free. Requests contain latitude, longitude and only
current wind speed, wind direction and weather code. The complete provider
response is never retained.

Defaults:

- request timeout: 3 seconds;
- maximum attempts: 3;
- exponential backoff: 0.1 to 2 seconds, with up to 0.05 seconds jitter;
- retry: timeout, network errors, HTTP 429, 500, 502, 503 and 504;
- no retry: invalid coordinates, other HTTP 4xx, malformed response;
- numeric `Retry-After` is honored.

Exhausted transient attempts have status `RETRY_EXHAUSTED` and preserve the
last failure class in `failure_code`. Permanent failures retain their direct
class. The original event is always preserved.

## Cache and circuit breaker

Each Flink subtask owns a 10,000-entry LRU TTL cache. Its key is latitude and
longitude rounded to two decimals plus the event-time 15-minute bucket. TTL is
300 seconds. It is intentionally operator-local: cache loss on recovery only
causes additional requests and cannot change event correctness. This is a
bounded optimization, not durable state.

The circuit starts `CLOSED`, opens after five exhausted transient requests for
30 seconds, then permits one `HALF_OPEN` probe. A successful probe closes it;
a failed probe reopens it.

## Stable output and degraded mode

Every record contains `weather_enrichment_status` and the same nested
`weather_enrichment` fields. Success carries normalized weather and explicit
units. Failure carries code/message/attempts. Bypass carries `NOT_REQUIRED`.
Optional weather failure does not drop or quarantine the aircraft event.

Failure evidence contains identifiers, location, timing and classification,
not a duplicate raw payload. Kafka delivery remains at-least-once; downstream
Iteration 6 must use `event_id` when reasoning about duplicates.

## Metrics

The client records request attempts, successes, failure classes, timeouts,
retries/recoveries, cache hits/misses, circuit-open responses, active requests,
and bounded latency samples with average/p95. The Flink router exposes success,
failure and bypass counters. Async capacity is a configured metric/limit;
queue saturation should also be read from Flink's async-operator runtime
metrics once a reporter is configured.

## Verification

Fast tests use a local threaded mock HTTP provider:

```powershell
python -m pytest projects/flight_ops_intelligence/tests_iteration5 -q
python -m pytest projects/flight_ops_intelligence/tests_iteration1 projects/flight_ops_intelligence/tests_iteration2 projects/flight_ops_intelligence/tests_iteration3 projects/flight_ops_intelligence/tests_iteration4 projects/flight_ops_intelligence/tests_iteration5 -q
python -m ruff check projects/flight_ops_intelligence
python -m compileall -q projects/flight_ops_intelligence
docker compose config --quiet
```

The load-oriented test sends six delayed requests through a three-request
client bound and proves overlap (`max_active >= 2`), respects the bound
(`max_active <= 3`), and completes faster than serial execution.

The full PyFlink/Kafka runtime test remains environment-gated until the Linux
Flink 2.2 image is successfully built and exercised. Do not treat static and
mock tests as evidence of checkpoint/restart behavior.

## Iteration 6 boundary

The next iteration may add Iceberg REST Catalog, MinIO, and checkpoint-aware
Flink sinks for enriched, quarantine, and failure records. No Iteration 6
storage components are implemented here.
