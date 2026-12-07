# Iteration 6: Iceberg REST Catalog, MinIO, and Flink sinks

## Architecture

```text
aviation.aircraft.enriched -----------\
aviation.aircraft.invalid -------------- Flink 2.0 SQL sink
aviation.aircraft.enrichment_failures-/
                                               v
                                  Iceberg REST Catalog
                                               |
                                      MinIO s3://flight-lakehouse/
```

Iteration 5 remains on PyFlink 2.2 because native Python asynchronous functions
require it. Iceberg 1.11 does not publish a Flink 2.2 runtime, so the storage
writer uses exact-aligned Flink 2.0, Iceberg's Flink 2.0 runtime, and Kafka 2.0
connector artifacts in a separate job connected by the existing Kafka
contracts. This is a deliberate runtime boundary.

## Ownership

| Resource | Owner | Notes |
|---|---|---|
| MinIO process and volume | Ansible in production; Compose in development | Service lifecycle and persistent volume |
| Bucket and private policy | `flight-minio-init` | Idempotent `mc mb --ignore-existing`; never managed by table provisioner |
| REST Catalog process | Ansible in production; Compose in development | Catalog metadata service |
| Warehouse URI | environment configuration | `s3://flight-lakehouse/` by default |
| Namespace and tables | `lakehouse.provision` | Idempotent PyIceberg catalog operations |
| Credentials | external secret injection | Only variable names are committed |
| Streaming writes | Flink SQL sink | Three checkpoint-coordinated inserts |
| Health/readiness | container health checks plus `lakehouse.verify` | Process health is distinct from snapshot readiness |

Terraform continues to own vSphere VMs only. It does not manage container
services or the bucket because no on-prem MinIO provider/state ownership has
been established. Ansible is the production service owner; the Compose profile
is the executable developer/integration topology.

## Tables

The `aviation` namespace contains:

- `flight_events_enriched`: typed canonical, rule, weather, pipeline fields and
  nullable airport placeholders for Iteration 7;
- `flight_events_quarantine`: raw evidence plus recoverable identifiers,
  Kafka coordinates and classified error fields;
- `flight_enrichment_failures`: minimal provider failure evidence.

All are Iceberg format v2 Parquet tables partitioned by `days(event_time)`.
PyIceberg creates the partition transform because Flink DDL cannot express
hidden transform partitioning. The target file size is 128 MiB and distribution
mode is `hash`.

Raw persistence is deferred. Kafka retention is not represented as durable raw
lakehouse storage.

## Credentials and startup

Copy `.env.example` to an ignored `.env` and set strong development credentials:

```powershell
$env:MINIO_ACCESS_KEY = "replace-me"
$env:MINIO_SECRET_KEY = "replace-with-a-long-secret"
docker compose --profile flight-integration --profile flight-lakehouse up -d --build
```

Startup order is MinIO, private bucket initialization, REST Catalog, table
provisioning, then the Flink sink. The sink requires all credential variables
and fails closed if any are missing.

## Commit and recovery semantics

Flink checkpoints every 10 seconds. Iceberg data files become visible only when
the checkpoint-coordinated commit creates a snapshot. Iceberg documents its
Flink sink as exactly-once within a successfully checkpointed job. This does not
make the complete pipeline globally exactly-once: upstream Kafka stages are
at-least-once, and manual consumer-group changes can replay records.

Operator state and Iceberg's committed checkpoint metadata prevent a normal
restart from recommitting a completed checkpoint. A failure after uploading
files but before catalog commit can leave unreferenced files; it should not
expose partial rows. Commit failures fail the checkpoint/job and are retried
through Flink recovery.

The live restart test must publish a deterministic `event_id`, wait for a
snapshot, restart the sink without changing its consumer group/checkpoint
volume, and confirm exactly one matching row. The opt-in integration assertion
enforces that final count.

## Schema evolution

Schemas have stable numeric field IDs. The unit test appends an optional field
with a new ID and verifies all existing definitions remain unchanged. Live
qualification should apply the optional field in an isolated test namespace,
refresh the table, write a new row, and confirm old rows read with null while
new rows carry the value. Destructive changes are not automated.

## Small files and maintenance

Ten-second development checkpoints can create small files under low traffic.
The 128 MiB target is aspirational; writers cannot span completed checkpoints
to reach it. Production checkpoint cadence must balance recovery time and file
count. Compaction, snapshot expiration, orphan cleanup, and metadata cleanup
are deliberately not scheduled in this iteration. Any future cleanup must use
retention windows, dry-run evidence, and concurrent-writer safeguards.

## Verification

```powershell
python -m pytest projects/flight_ops_intelligence/tests_iteration6 -q
python -m ruff check projects/flight_ops_intelligence/lakehouse projects/flight_ops_intelligence/tests_iteration6
python -m compileall -q projects/flight_ops_intelligence/lakehouse
docker compose config --quiet

$env:RUN_FLIGHT_LAKEHOUSE_INTEGRATION = "1"
$env:FLIGHT_TEST_EVENT_ID = "deterministic-event-id"
python -m pytest projects/flight_ops_intelligence/tests_integration/test_iceberg_lakehouse.py -q
python -m projects.flight_ops_intelligence.lakehouse.verify
```

`verify` reports table locations, schema IDs, daily partition specs and current
snapshot IDs without mutating storage.

## Limitations

- The Docker topology is not proof of a production Ansible/vSphere deployment.
- Live snapshots, restart recovery and MinIO object evidence must be collected
  from a successful integration run.
- Quarantine records without a recoverable event timestamp use the quarantine
  timestamp as their table partition time only after the source contract is
  adjusted; current SQL requires the schema's required timestamp.
- Airport columns remain null until Iteration 7.

Iteration 7 may independently ingest and version `airports.csv`, distribute the
reference through Flink-managed state, add spatial candidate selection and
populate the existing nullable airport columns. It is not implemented here.
