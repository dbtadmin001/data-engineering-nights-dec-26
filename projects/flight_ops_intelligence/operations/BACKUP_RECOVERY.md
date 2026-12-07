# Backup, Retention and Recovery

## Coverage

| Asset | Protection |
|---|---|
| Terraform state | Encrypted, versioned off-host copy before/after apply; restricted local file |
| Ansible | Git plus externally backed-up Vault source; generated inventory reproducible |
| Kafka | Transient transport with configured retention; offsets recorded for replay; no broker-volume backup claim |
| Flink | Durable savepoints and versioned job/config; checkpoints support failure recovery, not backup |
| MinIO/Iceberg | Version-aware off-host `mc mirror`, metadata and data files together; validate checksums |
| Trino | Git-backed catalog, access rules and view SQL |
| API/dashboard | Reproducible immutable image/release plus configuration metadata |
| Observability | Git-backed dashboards/rules; 15-day metrics and 7-day logs are operational history, not durable audit |

Run `scripts/onprem_backup.ps1` without `-Execute` for a safe configuration
backup preview. Runtime warehouse backup requires an approved off-host target:

```bash
mc mirror --preserve --overwrite flight/flight-lakehouse backup/flight-lakehouse
```

Never back up only Iceberg metadata or only data objects. Capture the catalog
configuration and record the most recent consistent snapshot IDs.

## Retention

- Kafka: retain enough for the agreed replay window; no deletion automation is
  introduced without measured storage growth.
- Quarantine/failures/event traces: retain 90 days initially, review after
  measured growth.
- Iceberg snapshots: protect at least seven days and the latest known-good
  release boundary; expiration is manual dry-run/review.
- Orphan cleanup: minimum age seven days, dry-run, no concurrent commits.
- Compaction: run only from measured small-file evidence.
- Prometheus: 15 days; Loki: 7 days.
- Simulator/load namespaces: delete only by explicit environment-guarded job.

## Recovery order

Host/storage → runtime → MinIO/Kafka → catalog → Flink state → Trino/views →
FastAPI → dashboard → observability. Validate each dependency readiness before
advancing.

Recovery procedures:

- Lost producer: redeploy immutable image/config; resume without changing event
  identity; reconcile duplicates.
- Lost Flink state: prefer compatible savepoint, otherwise documented offset
  replay into an isolated target.
- Kafka offset correction: follow the separate-group replay procedure; never
  casually reset the primary group.
- Catalog restart: restore config and warehouse access, then verify table
  metadata before writers.
- MinIO restore: restore all metadata/data objects preserving keys/versions,
  verify hashes and Iceberg snapshots before writes.
- Accidental Iceberg change: stop writers, inspect snapshots, use supported
  rollback, reconcile, then resume.
- Trino loss: redeploy catalog/access/view definitions; streaming is unaffected.
- API/dashboard/observability: redeploy previous immutable release and verify
  health/readiness.
- Terraform state: freeze changes, restore the versioned state, run refresh-only
  plan, import verified existing resources rather than recreate.

Single-host disk loss is not recoverable without a verified off-host MinIO
backup and Terraform/Vault backup. Kafka data and un-savepointed Flink state may
be unrecoverable under the current topology.

## Scoped recovery exercise

The mock-weather container was built, started, reached healthy, returned known
data, stopped and recreated successfully in Iteration 11. This demonstrates
stateless dependency redeployment only. It does not demonstrate warehouse or
Flink-state recovery. No safe full data recovery exercise was possible because
the complete stack remains unavailable; no RTO/RPO claim is made.
