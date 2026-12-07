# Global Flight Interceptor: End-to-End Pipeline Tutorial

This tutorial explains the implemented development pipeline from OpenSky
ingestion to the user dashboard. It also explains the three different notions
of time in the system, Kafka ordering, Flink watermarks and deduplication,
consumer offsets, Iceberg incremental writes, Trino queries, and the correct
way to add incrementally refreshed Trino materialized views.

## 1. What is running

The online path is:

```text
OpenSky
  -> Python producer
  -> Kafka raw topic
  -> Flink validation
  -> valid topic / quarantine topic
  -> Flink event-time classification and deduplication
  -> unique topic / late topic / duplicate topic
  -> Flink conditional weather gate
  -> enrichment-required topic / not-required topic
  -> asynchronous Open-Meteo worker
  -> enriched topic / enrichment-failure topic
  -> Flink airport broadcast-state enrichment
  -> airport-enriched topic
  -> Flink SQL Iceberg sinks
  -> Iceberg REST Catalog + Parquet in MinIO
  -> Trino analytics views
  -> FastAPI
  -> React dashboard
```

Prometheus, Grafana, Loki, and Promtail form the engineering-observability
plane. Grafana is not the user dashboard: the React application is.

Important current-state fact: the SQL in `analytics/sql/00_views.sql` creates
ordinary Trino views. The event data is physically materialized incrementally
in Iceberg, but the seven analytics objects are currently logical views. A
Trino materialized-view option is described in section 11; it is not correct to
claim that the current views are materialized.

## 2. Start the complete development stack

Run commands from the repository root. Populate the root `.env` first. Keep
OpenSky credentials in the mounted JSON secret; never put them in this
tutorial, source control, or a container image.

```powershell
docker compose --profile flight-integration --profile flight-lakehouse --profile flight-observability up -d --build
docker compose ps
```

Useful local endpoints:

| Service | URL |
|---|---|
| User dashboard | `http://localhost:15173` |
| FastAPI documentation | `http://localhost:18000/docs` |
| FastAPI health | `http://localhost:18000/api/v1/health` |
| Flink | `http://localhost:18081` |
| Trino | `http://localhost:18080` |
| MinIO console | `http://localhost:19001` |
| Grafana | `http://localhost:13000` |
| Prometheus | `http://localhost:19090` |

Check the data-serving path:

```powershell
Invoke-RestMethod http://localhost:18000/api/v1/ready
Invoke-RestMethod http://localhost:18000/api/v1/overview
Invoke-RestMethod "http://localhost:18000/api/v1/events/map?limit=20"
```

Inspect service logs without displaying secrets:

```powershell
docker compose logs --tail 100 flight-producer
docker compose logs --tail 100 flight-weather-worker
docker compose logs --tail 100 flight-query-api
```

## 3. Ingestion and the canonical event

`modules/producer.py` polls OpenSky every
`OPENSKY_POLL_INTERVAL_SECONDS` (10 seconds by default).
`modules/opensky_ingestion.py` maps each state vector into the canonical
contract. The producer sends the event to `aviation.aircraft.raw`.

The important identifiers and timestamps are:

| Field | Meaning |
|---|---|
| `event_id` | Deterministic SHA-256 identity derived from aircraft, source event time, schema version, and the source fingerprint |
| `aircraft_id` | OpenSky ICAO24 aircraft identifier |
| `event_time` | When OpenSky says the position was observed |
| `ingested_at` | When this producer accepted and mapped the observation |
| Kafka record timestamp | Broker-record metadata; useful operationally, but not the business event clock |

The Kafka message key is `aircraft_id`. Kafka only guarantees ordering within a
partition, not across a topic. Using the aircraft as the key makes successive
positions for the same aircraft land in the same partition while partitions
still process different aircraft in parallel.

The producer uses `acks=all`, retries, and idempotent production. Idempotent
production prevents retry duplicates within a producer session. It does not
replace business deduplication after restarts, which is why `event_id` and
Flink state are still required.

## 4. Validation and quarantine

The first Flink job consumes `aviation.aircraft.raw` with consumer group
`flight-interceptor-validation-dev`. It includes Kafka topic, partition, and
offset metadata in quarantine evidence.

Valid records go to `aviation.aircraft.valid`. Invalid records go to
`aviation.aircraft.invalid` with an error stage, category, code, message, raw
payload, and source Kafka coordinates. Bad data is therefore observable and
replayable rather than silently discarded.

The source starts from committed group offsets, falling back to earliest when
there is no committed offset. Checkpointing is enabled every 10 seconds by
default. The Kafka sink is at-least-once, so a recovery can replay records
around the last successful checkpoint. The next job's deterministic
deduplication is the protection against resulting duplicate business events.

## 5. Event time, clock differences, and out-of-order records

There is no single “pipeline time.” Keep these clocks separate:

```text
event_time          OpenSky observation time
ingested_at         producer receipt/mapping time
Flink processing    worker clock while evaluating the event
persisted_at        Iceberg sink commit time
dashboard refresh   browser request time
```

Useful differences are:

```text
source-to-producer delay = ingested_at - event_time
storage pipeline delay   = persisted_at - ingested_at
display staleness        = now - max(event_time)
```

These differences measure different problems. A current dashboard refresh
cannot make old source data fresh, and a low producer delay does not prove the
Iceberg sink has caught up.

### Watermark behavior

`flink/event_time_job.py` assigns timestamps from `event_time` and uses a
bounded-out-of-orderness watermark:

```text
watermark ~= highest observed event_time - 30 seconds
```

The defaults are:

| Setting | Default | Purpose |
|---|---:|---|
| `FLINK_MAX_OUT_OF_ORDER_SECONDS` | 30 | Accept bounded reordering |
| `FLINK_IDLE_SOURCE_TIMEOUT_SECONDS` | 60 | Stop an idle partition from holding back all watermarks |
| `FLINK_MAX_EVENT_AGE_SECONDS` | 3600 | Reject events over one hour old as `STALE` |
| `FLINK_MAX_FUTURE_SKEW_SECONDS` | 60 | Reject implausibly future events |
| `FLINK_DEDUPLICATION_TTL_SECONDS` | 86400 | Remember event IDs for one day |

An event is classified as follows:

1. More than 60 seconds ahead of processing time: `FUTURE_DATED`.
2. More than one hour behind processing time: `STALE`.
3. At or behind the current watermark: `LATE`.
4. Behind the approximate maximum seen time but ahead of the watermark:
   `OUT_OF_ORDER_ACCEPTED`.
5. Otherwise: `ON_TIME`.

Late, stale, and future-dated records go to `aviation.aircraft.late`.
Accepted out-of-order records continue through the normal pipeline with their
classification recorded in `temporal_metadata`.

### Stateful deduplication

The event-time job keys state by deterministic `event_id`. The first event ID
is emitted to `aviation.aircraft.unique`; another occurrence within the
24-hour state TTL is routed to `aviation.aircraft.duplicates`. Expired state is
never returned.

The TTL must be longer than the allowed out-of-order interval. It bounds state
growth, but it also defines the guarantee: the same event replayed after the TTL
can be treated as new. Retention, replay windows, and the TTL must therefore be
designed together.

## 6. How consumers keep pace with brokers

Kafka partitions are the units of parallelism and ordering. Within a consumer
group, one partition is assigned to at most one active consumer instance.
Adding consumers helps only until the number of active consumers reaches the
number of partitions.

Each stage has a distinct group:

| Consumer | Input | Output |
|---|---|---|
| Validation Flink job | raw | valid, invalid |
| Event-time Flink job | valid | unique, late, duplicates |
| Rule-gate Flink job | unique | enrichment required, not required |
| Weather worker | both rule outcomes | enriched, failures |
| Airport Flink job | enriched + airport reference | airport enriched |
| Iceberg Flink SQL job | persisted topics | three Iceberg tables |

Flink Kafka source positions are part of Flink checkpoints. On successful
recovery, the job restores operator state and source positions together.
Do not infer Flink health solely from a conventional Kafka group listing; use
Flink job state, successful checkpoints, source lag, output offsets, and
end-to-end freshness together.

The Python weather worker uses manual offset commits. It consumes a bounded
batch, enriches requests concurrently, flushes its idempotent producer, and
then synchronously commits the consumed offsets. A crash before the commit can
replay a batch, which is safer than losing it. Downstream deterministic event
identity must remain intact.

Consumer lag is:

```text
lag(partition) = broker high watermark - consumer position
```

If lag rises continuously, determine which stage first has current input but
stale output. Common causes are insufficient task slots, Open-Meteo rate
limiting/circuit opening, checkpoint failure, a stopped sink, or disk pressure.
Do not increase every consumer's parallelism blindly: preserve the same-key
ordering and check topic partition counts first.

## 7. Conditional weather enrichment

The gate evaluates every valid unique event using one explainable rule:

```text
altitude_feet < FLIGHT_LOW_ALTITUDE_THRESHOLD_FEET
```

The default threshold is 5,000 ft. Exact equality is not required. The result
stores the rule ID, rule version, operator, input altitude, threshold, outcome,
and reason—not just a Boolean.

Both branches continue into the weather worker:

- `ENRICHMENT_REQUIRED` calls Open-Meteo with bounded concurrency, rate
  limiting, retries, backoff, cache, and a circuit breaker.
- `NOT_REQUIRED` makes no external API call and is explicitly recorded as
  `weather_enrichment_status = 'NOT_REQUIRED'`.

Failed required enrichments retain the event and produce separate failure
evidence. This preserves analytical completeness without pretending a provider
failure was a successful observation.

## 8. Airport reference enrichment

`airports.csv` is loaded as a versioned snapshot into the compacted airport
reference topic. Cell updates are written first and `SNAPSHOT_END` activates
the version only after the complete snapshot is available.

The airport Flink job broadcasts that reference state to workers. It examines
nearby one-degree grid cells, computes Haversine distance for candidates, and
records the matched airport, distance, method, candidate count, reference
version, and match status. The current maximum match distance is 250 km.

This broadcast design avoids a remote lookup for every flight event. It is
appropriate while the reference dataset fits in worker memory.

## 9. Incremental persistence into Iceberg

The Flink SQL sink consumes only records after its restored Kafka positions and
executes a checkpointed statement set:

- enriched events -> `aviation.flight_events_enriched`
- invalid events -> `aviation.flight_events_quarantine`
- provider failures -> `aviation.flight_enrichment_failures`

Tables use Iceberg format v2, Parquet, and hidden day partitioning on
`event_time`. Each successful streaming checkpoint atomically commits new data
files and a new Iceberg snapshot. Existing files are not recopied on every
checkpoint.

This is incremental append, not row-level CDC. A position observation is an
immutable event. “Only updates” here means only newly consumed event records
are appended. There is no mutable aircraft row that is repeatedly overwritten.
If a future source supplies corrections, model them explicitly and use an
Iceberg v2 `MERGE`, equality deletes, or a separate current-state table.

Exactly-once must be stated by boundary:

- Flink SQL checkpointing and the Iceberg sink provide atomic checkpoint
  commits.
- Several intermediate Kafka sinks are configured at-least-once.
- Stable event IDs plus the event-time dedup stage reduce duplicate business
  events before persistence.
- A replay after the dedup TTL is not guaranteed to be suppressed.

## 10. Query the real data with Trino

Run Trino SQL from its container:

```powershell
docker compose exec flight-trino trino --user flight_admin --catalog flight_lakehouse --schema aviation
```

### Inventory and freshness

```sql
SHOW SCHEMAS;
SHOW TABLES;

SELECT
    count(*) AS rows,
    min(event_time) AS earliest_event,
    max(event_time) AS data_through,
    date_diff('second', max(event_time), current_timestamp) AS source_staleness_s,
    date_diff('second', max(persisted_at), current_timestamp) AS sink_staleness_s
FROM flight_events_enriched;
```

### Separate source delay from pipeline delay

```sql
SELECT
    approx_percentile(
        CAST(date_diff('second', event_time, ingested_at) AS DOUBLE), 0.50
    ) AS source_delay_p50_s,
    approx_percentile(
        CAST(date_diff('second', event_time, ingested_at) AS DOUBLE), 0.95
    ) AS source_delay_p95_s,
    approx_percentile(
        CAST(date_diff('second', ingested_at, persisted_at) AS DOUBLE), 0.50
    ) AS pipeline_delay_p50_s,
    approx_percentile(
        CAST(date_diff('second', ingested_at, persisted_at) AS DOUBLE), 0.95
    ) AS pipeline_delay_p95_s
FROM flight_events_enriched
WHERE event_time >= current_timestamp - INTERVAL '1' HOUR;
```

### Verify event-time classification retained in recent events

The current Iceberg table does not expose `temporal_metadata.classification` as
a typed column, and the late and duplicate Kafka topics are not persisted.
Therefore Trino can calculate timing distributions, but exact `LATE` and
`DUPLICATE` counts are intentionally `NULL` in `pipeline_data_quality`. Use
Flink metrics/Kafka for those counts, or extend the Iceberg sink with audit
tables before claiming Trino has them.

### Weather selection and outcomes

```sql
SELECT
    weather_enrichment_required,
    weather_enrichment_status,
    rule_reason,
    count(*) AS events
FROM flight_events_enriched
WHERE event_time >= current_timestamp - INTERVAL '1' HOUR
GROUP BY 1, 2, 3
ORDER BY events DESC;
```

### Airport matching

```sql
SELECT
    airport_match_status,
    count(*) AS events,
    round(100.0 * count(*) / sum(count(*)) OVER (), 2) AS percentage
FROM flight_events_enriched
WHERE event_time >= current_timestamp - INTERVAL '1' HOUR
GROUP BY 1
ORDER BY events DESC;
```

### Latest position per aircraft

```sql
WITH ranked AS (
    SELECT *,
        row_number() OVER (
            PARTITION BY aircraft_id
            ORDER BY event_time DESC, event_id DESC
        ) AS position_rank
    FROM flight_events_enriched
    WHERE event_time >= current_timestamp - INTERVAL '15' MINUTE
)
SELECT aircraft_id, callsign, event_time, latitude, longitude,
       altitude_feet, nearest_airport_code, weather_enrichment_status
FROM ranked
WHERE position_rank = 1
ORDER BY event_time DESC
LIMIT 500;
```

### Inspect incremental Iceberg snapshots and files

Quote table names containing `$`:

```sql
SELECT committed_at, snapshot_id, parent_id, operation, summary
FROM "flight_events_enriched$snapshots"
ORDER BY committed_at DESC
LIMIT 20;

SELECT count(*) AS active_files,
       format('%s', sum(file_size_in_bytes)) AS bytes_in_active_files,
       sum(record_count) AS records_in_active_files
FROM "flight_events_enriched$files";

SELECT partition, record_count, file_count, total_size
FROM "flight_events_enriched$partitions"
ORDER BY partition DESC;
```

Repeated `append` snapshots with newly added records demonstrate streaming
incremental writes. They do not by themselves prove end-to-end exactly-once.

## 11. Trino views versus materialized views

### Current implementation

The current objects are created with:

```sql
CREATE OR REPLACE VIEW ...
```

They always read the current Iceberg snapshot and calculate their results at
query time. FastAPI uses these governed views with fixed SQL, parameters,
bounded time ranges, result limits, connection limits, and short caches.

### Add an incrementally refreshed Iceberg materialized view

Trino 483's Iceberg connector supports materialized views. Incremental refresh
is enabled by default, but make the setting explicit in
`platforms/onprem/docker/flight-trino/etc/catalog/flight_lakehouse.properties`:

```properties
iceberg.incremental-refresh-enabled=true
```

After changing a catalog property, rebuild and restart Trino:

```powershell
docker compose --profile flight-lakehouse up -d --build flight-trino
```

For the highest chance of an incremental refresh, keep the materialized-view
definition deterministic, based only on Iceberg tables, and append-compatible.
Do not embed `current_timestamp - interval ...` in the materialized definition:
the meaning changes with wall-clock time and old rows would need deletion.
Materialize immutable rows, then put the rolling-window predicate in a logical
view above it.

Example:

```sql
CREATE MATERIALIZED VIEW
    flight_lakehouse.aviation_analytics.flight_events_serving_mv
GRACE PERIOD INTERVAL '5' MINUTE
WHEN STALE INLINE
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['event_date']
)
AS
SELECT
    CAST(event_time AS DATE) AS event_date,
    event_id,
    aircraft_id,
    source,
    callsign,
    event_time,
    ingested_at,
    persisted_at,
    altitude_feet,
    latitude,
    longitude,
    weather_enrichment_required,
    weather_enrichment_status,
    rule_reason,
    nearest_airport_code,
    nearest_airport_name,
    nearest_airport_distance_km,
    airport_match_status,
    wind_speed,
    wind_speed_unit
FROM flight_lakehouse.aviation.flight_events_enriched;

REFRESH MATERIALIZED VIEW
    flight_lakehouse.aviation_analytics.flight_events_serving_mv;
```

Then define rolling analytics logically over the materialized rows:

```sql
CREATE OR REPLACE VIEW
    flight_lakehouse.aviation_analytics.recent_serving_events
SECURITY DEFINER AS
SELECT *
FROM flight_lakehouse.aviation_analytics.flight_events_serving_mv
WHERE event_time >= current_timestamp - INTERVAL '24' HOUR;
```

Schedule `REFRESH MATERIALIZED VIEW` after the Iceberg sink's expected commit
interval—for example every minute. Trino records the source Iceberg snapshot
IDs at refresh. If the definition and intervening source snapshots are
eligible, the connector scans and appends only the delta. Trino may choose a
full refresh when the definition is too complex or required snapshot history
is unavailable; setting incremental refresh to `true` allows it but does not
force an unsafe plan.

### Prove that only the delta was materialized

Before and after adding source events:

```sql
SHOW SESSION LIKE 'flight_lakehouse.incremental_refresh_enabled';

SHOW CREATE MATERIALIZED VIEW
    flight_lakehouse.aviation_analytics.flight_events_serving_mv;

SELECT committed_at, snapshot_id, parent_id, operation, summary
FROM flight_lakehouse.aviation_analytics."flight_events_serving_mv$snapshots"
ORDER BY committed_at DESC;
```

The first command returns `true` on the current Trino 483 development
container. Trino also exposes `system.metadata.materialized_views`, but the
repository's file-based access policy currently denies reads of system tables.
Grant that metadata permission deliberately before using the system table; do
not weaken the read-only API user's policy merely for this check.

Run another refresh:

```sql
SET SESSION flight_lakehouse.incremental_refresh_enabled = true;
REFRESH MATERIALIZED VIEW
    flight_lakehouse.aviation_analytics.flight_events_serving_mv;
```

Evidence for an incremental refresh is a new materialized-view snapshot whose
summary reports appended delta records/files without deleting and rebuilding
the existing storage. Also compare the materialized row-count increase with
the source table's added-record count between its recorded snapshot IDs.

For a direct source-delta audit, Trino exposes Iceberg `table_changes`:

```sql
SELECT _change_type, count(*)
FROM TABLE(
    flight_lakehouse.system.table_changes(
        schema_name => 'aviation',
        table_name => 'flight_events_enriched',
        start_snapshot_id => 1111111111111111111,
        end_snapshot_id => 2222222222222222222
    )
)
GROUP BY 1;
```

Replace the IDs with consecutive values from
`"flight_events_enriched$snapshots"`. This is also the foundation for a custom
incremental aggregate job when a Trino materialized-view definition is not
eligible for incremental refresh.

Official references:

- [Trino `CREATE MATERIALIZED VIEW`](https://trino.io/docs/current/sql/create-materialized-view.html)
- [Trino `REFRESH MATERIALIZED VIEW`](https://trino.io/docs/current/sql/refresh-materialized-view.html)
- [Trino Iceberg connector: materialized views, snapshots, and `table_changes`](https://trino.io/docs/current/connector/iceberg.html)

## 12. API and dashboard serving

FastAPI never accepts arbitrary SQL. `api/repository.py` contains a fixed query
allowlist and binds user values as DB-API parameters. It enforces:

- maximum page and result sizes;
- maximum time range;
- query timeout and bounded connections;
- rate limit and request-size limit;
- short event and aggregate caches;
- read-only `flight_api` Trino access.

Key routes are:

```text
GET /api/v1/overview
GET /api/v1/events/recent
GET /api/v1/events/map
GET /api/v1/coverage/regions
GET /api/v1/alerts
GET /api/v1/metrics/enrichment
GET /api/v1/metrics/data-quality
GET /api/v1/airports/summary
GET /api/v1/events/{event_id}/trace
```

The live map query first keeps the latest row for each aircraft, then spatially
ranks results across coarse global cells so a high-density region does not
consume the entire result limit.

Default refresh rates are deliberately different:

| Layer | Default |
|---|---:|
| OpenSky polling | 10 seconds |
| Flink checkpoints | 10 seconds |
| Dashboard live map | 15 seconds |
| Dashboard overview | 30 seconds |
| Dashboard health | 15 seconds |
| API event cache | 5 seconds |
| API aggregate cache | 30 seconds |

The React dashboard calls FastAPI only; it does not query Trino, Kafka, or
MinIO from the browser. Nginx serves the compiled application and proxies
`/api`, keeping the production deployment same-origin.

## 13. End-to-end verification

Use one recent event to trace the serving path:

```powershell
$events = Invoke-RestMethod "http://localhost:18000/api/v1/events/recent?limit=1"
$eventId = $events.data[0].event_id
Invoke-RestMethod "http://localhost:18000/api/v1/events/$eventId/trace"
```

Then compare API and Trino:

```sql
SELECT *
FROM flight_lakehouse.aviation_analytics.event_evidence
WHERE event_id = '<event-id>'
ORDER BY evidence_time, evidence_type;
```

An end-to-end check is successful when:

1. The producer is polling and raw offsets advance.
2. All required Flink jobs are running and checkpoints complete.
3. Downstream topic offsets advance without permanently increasing lag.
4. Iceberg creates recent snapshots and `max(persisted_at)` advances.
5. Trino returns the event from governed analytics.
6. FastAPI readiness succeeds and the event trace is returned.
7. The dashboard shows a recent `data_through` value and its refresh indicator.

## 14. Operational cautions

- This dev deployment uses one Redpanda broker, one Flink JobManager, one
  TaskManager, one Trino node, and one MinIO node. It validates behavior but is
  not evidence of production high availability.
- Kafka stores the same logical event across several stage topics. Broker
  storage can therefore be much larger than the final Parquet data. Set and
  monitor topic retention independently.
- Frequent Iceberg checkpoints can create small files. Schedule compaction and
  snapshot expiry only under a tested retention policy.
- Persist late and duplicate audit topics into Iceberg if analysts must query
  exact historical counts in Trino.
- A materialized view needs an explicit refresh scheduler and freshness alert.
  It is not automatically refreshed merely because its source Iceberg table
  receives a new snapshot.
- For production, use shared durable Flink checkpoint storage, replicated
  Kafka/object storage, multiple failure-domain-aware workers, TLS, secret
  management, backups, and Ansible-managed immutable configuration.
