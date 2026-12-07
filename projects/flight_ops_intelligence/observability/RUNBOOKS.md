# Operational Runbooks

Use correlation/event IDs for application evidence and service/checkpoint IDs
for infrastructure evidence. Never reset offsets or delete state as a first
response.

| ID / symptom | Impact and checks | Safe remediation, verification, escalation/rollback |
|---|---|---|
| `PRODUCER_NOT_POLLING` | Freshness falls. Check producer logs, source mode, last success, DNS/auth. | Restart once after configuration check; verify publish offset advances. Escalate if two intervals fail. Roll back config/image. |
| `KAFKA_LAG_GROWING` | Freshness degrades. Identify topic/group/partition and Flink backpressure. | Remove downstream cause or scale within tested limit; verify lag trend reaches zero. Never reset offsets. |
| `FLINK_JOB_FAILED` | Stage output stops. Check job exception, restart count, latest completed checkpoint. | Restore from latest compatible checkpoint/savepoint; verify offsets/state and reconcile. Roll back artifact if schema/state incompatible. |
| `CHECKPOINTS_FAILING` | Recovery guarantee weakens. Check duration, storage, alignment, MinIO/catalog. | Restore dependency/capacity; require two successful checkpoints. Escalate before checkpoint age exceeds recovery tolerance. |
| `SUSTAINED_BACKPRESSURE` | Lag and latency grow. Locate first backpressured operator and async saturation. | Correct dependency or use measured parallelism. Verify throughput exceeds ingress. Roll back scaling if checkpoint stability worsens. |
| `WEATHER_API_UNAVAILABLE` | Required enrichments fail; non-required flow should continue. Check mock/provider status, timeouts, circuit. | Preserve originals, allow bounded retries/circuit; verify failure table and recovery probes. Never high-volume test public API. |
| `ENRICHMENT_FAILURE_HIGH` | Weather fields unavailable. Split by failure code and exclude `NOT_REQUIRED`. | Fix provider/network/config; verify success denominator and retry recovery. Escalate sustained >5% for 15m. |
| `ICEBERG_COMMITS_FAILING` | Query-visible data stops. Check REST, MinIO, checkpoint and commit logs. | Restore dependencies, then verify snapshot exactly once and reconcile IDs. Do not manually mark commits successful. |
| `MINIO_UNAVAILABLE` | Lakehouse read/write stops. Check health, disk, permissions and network. | Restore service/storage; verify object and snapshot consistency. Escalate immediately for disk corruption; do not recreate bucket. |
| `TRINO_UNAVAILABLE` | API readiness and queries fail; streaming continues. Check coordinator/catalog. | Restart after catalog check; verify `/ready` and governed views. No transformation workaround in API. |
| `FASTAPI_NOT_READY` | Dashboard data unavailable. Check `/health`, `/ready`, Trino timeout and logs by correlation ID. | Restore Trino or restart API; verify scrape and one bounded query. Roll back API image on repeat failures. |
| `DASHBOARD_STALE` | Users see old data. Compare `data_through`, API freshness and upstream state. | Restore earliest stale stage; verify warning clears. Do not hide the stale indicator. |
| `DISK_CAPACITY_LOW` | Writes/checkpoints may fail. Check MinIO, checkpoints, Loki/Prometheus retention. | Apply documented retention/compaction; verify >20% free. Never delete Iceberg files outside table maintenance. |
| `EXCESSIVE_SMALL_FILES` | Query and metadata cost grow. Inspect snapshot/file distribution. | Run tested Iceberg rewrite/expire procedure in maintenance window; validate snapshot and rollback reference. |
| `MALFORMED_SOURCE` | Quarantine/log volume rises. Sample bounded redacted errors and schema versions. | Fix source mapping/contract; keep valid stream running. Replay only after validation. |

## Safe replay procedure

1. Record incident window, source topic partitions, start/end offsets or
   timestamps, current consumer offsets, checkpoint and Iceberg snapshot.
2. Create a new replay topic/group and isolated Iceberg namespace/branch.
   Never reset the primary group in place.
3. Copy only the bounded range with original event IDs and schema metadata.
4. Run the same validation/deduplication/enrichment versions, using the local
   mock for load-like volume.
5. Reconcile generated, terminal, enrichment and Iceberg counts; compare a
   deterministic event-ID sample.
6. Promote through a reviewed merge/insert that rejects existing event IDs.
7. Retain the original snapshot and replay offsets until validation completes.
8. Roll back to the recorded snapshot and remove only isolated replay artifacts
   if reconciliation fails.

Escalate before replay if event IDs are missing/non-deterministic, source
retention no longer covers the interval, checkpoint and target snapshot do not
align, or the target table cannot reject duplicates.
