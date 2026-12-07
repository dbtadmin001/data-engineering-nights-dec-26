# Iteration 7: OurAirports reference and nearest-airport enrichment

## Architecture and pipeline order

```text
airports.csv
  → independent validator/versioner
  → aviation.reference.airports (single-partition compacted Kafka topic)
  → Flink broadcast state

aviation.aircraft.enriched
  → grid candidate lookup
  → Haversine ranking
  → aviation.aircraft.airport_enriched
  → Iteration 6 Iceberg sink
```

The processing order remains:

```text
validate → deduplicate → low-altitude rule → async weather → airport match → Iceberg
```

Airport matching does not affect weather selection, so there is no benefit in
destabilizing Iterations 4 and 5. The Iceberg sink now consumes
`aviation.aircraft.airport_enriched`.

## Reference ingestion and quality

The loader reads `AIRPORTS_SOURCE_PATH`; it is not part of the flight producer.
The SHA-256 of the complete CSV is the immutable source version. Every canonical
airport stores that version and the UTC load time.

Eligible types default to:

- `large_airport`;
- `medium_airport`;
- `small_airport`.

Heliports, seaplane bases, balloon ports, closed airports and other types are
classified as `UNSUPPORTED_AIRPORT_TYPE`, not silently used. Other classified
failures include missing/duplicate ID, missing/duplicate identifier, missing
name/location, invalid coordinates and invalid numeric values. Invalid evidence
is published to `aviation.reference.airports.invalid`.

For the current 85,818-line file:

```text
eligible valid airports: 47,972
classified invalid/ineligible rows: 37,846
grid cells: 9,399
serialized broadcast payload: 17.72 MiB
```

The in-memory Java/Python representation will be larger than serialized bytes;
plan approximately 2–4 times that amount per parallel Flink subtask and measure
the live task-manager heap before production sizing.

## Refresh and rollback

The reference topic is deliberately one partition so snapshot messages are
observed in order:

1. `SNAPSHOT_START`;
2. versioned `UPSERT_CELL` records;
3. `SNAPSHOT_END`;
4. `DELETE_CELL` records for cells removed from the previous manifest.

Flink activates a version only at `SNAPSHOT_END`, so partially loaded snapshots
are not queried. Broadcast state is checkpointed and restored with the job.
Cell deletion removes obsolete state. The manifest is atomically replaced only
after Kafka delivery succeeds.

The reference source starts from the compacted topic's earliest available
records on a fresh deployment so it can rebuild state regardless of consumer
group offsets. A checkpoint restore supersedes that initializer and restores
the reference offsets and broadcast state consistently.

Refresh does not restart flight ingestion, rule evaluation or weather
enrichment. Rollback means republishing the earlier CSV; its earlier hash
becomes active again. Keep historical source files outside the application
container if rollback is an operational requirement.

## Spatial strategy

Airports are grouped into 1° latitude/longitude cells. For each aircraft, the
matcher calculates a latitude/longitude bounding box large enough to cover the
configured 250 km maximum distance, including neighboring cells. Longitude
wraps across the international date line. Near the poles all necessary
longitude cells are considered.

Only airports in candidate cells receive the final Haversine calculation. This
guarantees that any airport within the configured maximum radius is considered.
It does not perform a global search to identify the mathematically nearest
airport when every airport is beyond that operational radius.

Tie-breaking is deterministic:

1. distance rounded to nine decimal places;
2. airport identifier;
3. airport ID.

Statuses:

- `MATCHED`: nearest candidate is within 250 km;
- `BEYOND_MAX_DISTANCE`: bounding-box candidate exists but is outside 250 km;
- `NO_CANDIDATE`: no airport exists in the bounded search area;
- `REFERENCE_UNAVAILABLE`: no completed snapshot is active;
- `INVALID_LOCATION`: aircraft coordinates are unusable.

Country boundaries do not affect geographic distance. The match stores airport
ID/code/name/type, distance in kilometres, reference version, method, status,
timestamp, candidates examined and matching latency.

## Benchmark

Command:

```powershell
python -m projects.flight_ops_intelligence.airports.benchmark
```

Deterministic seed 42, 100 globally sampled eligible airports:

```text
airports: 47,972
average candidates examined: 427.46
indexed time: 0.1635 seconds
brute-force time: 25.8559 seconds
measured speedup: 158.18x
within-range agreement with brute force: 100%
```

This is local development evidence, not a production latency service-level
objective.

## Iceberg evolution

Iteration 6 already reserved core nullable airport columns. Iteration 7 adds
optional columns with new stable field IDs:

- nearest airport type;
- matching method;
- match timestamp;
- candidates examined;
- matching latency.

The provisioner compares existing field names and uses Iceberg additive schema
updates for missing optional fields. Existing records remain readable with null
airport values; new sink rows populate them. Live REST Catalog evolution still
requires runtime qualification because the prior Docker pull was blocked.

## Metrics

Loader summaries expose valid/invalid records, version, cells and removals.
Flink counters expose events evaluated, matches, non-matches, invalid
locations, reference cell updates and total candidates examined. Each result
stores candidate count and matching latency, supporting later averages and
distance distributions. Active version, record count and cell count are stored
in checkpointed broadcast state.

## Verification

```powershell
python -m pytest projects/flight_ops_intelligence/tests_iteration1 projects/flight_ops_intelligence/tests_iteration2 projects/flight_ops_intelligence/tests_iteration3 projects/flight_ops_intelligence/tests_iteration4 projects/flight_ops_intelligence/tests_iteration5 projects/flight_ops_intelligence/tests_iteration6 projects/flight_ops_intelligence/tests_iteration7 -q
python -m ruff check projects/flight_ops_intelligence
python -m compileall -q projects/flight_ops_intelligence
docker compose --profile flight-integration --profile flight-lakehouse config --quiet
git diff --check
```

Tests cover validation, duplicates, refresh addition/removal, snapshot
reconstruction, nearby selection, cell boundaries, deterministic ties, empty
candidates, maximum distance, invalid coordinates, date-line wrapping, polar
coverage and indexed-versus-brute-force agreement.

## Known limitations

- Full Kafka/Flink checkpoint restore and live Iceberg evolution remain
  environment-gated until the container images can be pulled.
- Broadcast state is replicated per Flink subtask; it is suitable for the
  current reference size but must be re-evaluated if the dataset grows greatly.
- The grid guarantees correctness only inside the configured maximum radius.
- Reference deletion records remain in the compacted topic as control records;
  this is intentional so a new job reconstructs the same final state.
- No Trino, FastAPI or dashboard work is included.

Iteration 8 may configure Trino over the resulting Iceberg tables, add governed
analytical views and validate partition pruning and event traces. It is not
implemented here.
