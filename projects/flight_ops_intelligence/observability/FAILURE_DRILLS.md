# Failure Drills and Recovery Evidence

Run only in the isolated development/load environment. Capture UTC start/end,
Prometheus screenshots, relevant Loki queries, Kafka offsets, Flink checkpoint
ID, Iceberg snapshot ID, and post-recovery reconciliation.

## Drill commands

| Drill | Inject | Expected behavior and verification |
|---|---|---|
| Producer restart | `docker compose restart flight-producer` where deployed | Buffered records flush; producer resumes; duplicates reconcile by ID |
| Kafka interruption | `docker compose stop flight-kafka` then `start` | Publish errors visible; consumers recover offsets; lag returns to baseline |
| Flink failure | restart one Flink job container | Restore checkpoint/state; no double Iceberg commit; record recovery seconds |
| Weather outage | select `partial-recovery.json` then `outage` scenario | Retries bounded, circuit opens, failure evidence persists, bypass stream flows |
| Catalog failure | stop/start `flight-iceberg-rest` | Sink/checkpoint fails honestly; commits resume without false success |
| MinIO failure | stop/start `flight-minio` | Sink backpressures/fails; objects remain consistent after recovery |
| Trino failure | stop/start `flight-trino` | Streaming continues; API readiness 503; dashboard degraded |
| FastAPI failure | stop/start `flight-query-api` | Pipeline continues; dashboard degraded; queries recover |
| Host restart | reboot only with change approval | Compose restart order reaches healthy state |

For each drill, abort if it targets non-load topics/namespaces, no recent
checkpoint exists, storage free space is below 20%, or reconciliation evidence
cannot be captured.

## Recovery record

No dependency drill was executed in this iteration because Docker could not
resolve required images due TLS handshake timeouts. Consequently:

- Flink checkpoint recovery is not demonstrated.
- Service, processing, freshness, and lag-clear recovery times are unmeasured.
- Kafka/Iceberg exactly-once behavior under injection is unverified.
- Host restart order is statically defined but not operationally proven.

These are blocking evidence gaps, not successful results.
