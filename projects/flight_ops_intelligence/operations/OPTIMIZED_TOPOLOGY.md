# Optimized development and production topology

## Development runtime

The default `flight-integration` profile uses one Flink session cluster:

- one JobManager;
- one TaskManager;
- short-lived job submission containers;
- five logical jobs sharing that runtime: validation, event-time/deduplication,
  conditional routing, airport matching, and the three-table Iceberg statement set;
- one small asynchronous Python weather worker (PyFlink 2.1 does not expose the
  asynchronous data-stream API);
- one short-lived airport reference loader.

The previous per-job mini-clusters remain disabled behind the
`flight-legacy` profile during migration and must not be deployed.

Start the complete deterministic dev stack in dependency order:

```bash
docker compose --profile flight-integration --profile flight-lakehouse \
  --profile flight-load up -d --build \
  flight-mock-weather flight-weather-worker \
  flight-flink-jobmanager flight-flink-taskmanager
docker compose --profile flight-integration run --rm flight-flink-submit
docker compose --profile flight-integration --profile flight-lakehouse \
  run --rm flight-flink-iceberg-submit
docker compose --profile flight-integration --profile flight-lakehouse \
  up -d flight-dashboard
docker compose --profile flight-observability up -d \
  flight-grafana flight-blackbox flight-promtail
docker compose --profile flight-integration run --rm flight-producer
```

Do not run the submission commands a second time while their jobs are already
listed as `RUNNING` in Flink. Stop or cancel the existing jobs first.

All development entry points are loopback-only:

| Service | Local URL |
| --- | --- |
| Dashboard | `http://localhost:15173` |
| Query API / OpenAPI | `http://localhost:18000/docs` |
| Flink UI | `http://localhost:18081` |
| Trino | `http://localhost:18080` |
| Iceberg REST | `http://localhost:18181` |
| MinIO API / console | `http://localhost:19000` / `http://localhost:19001` |
| Kafka bootstrap | `localhost:19092` |
| Prometheus | `http://localhost:19090` |
| Grafana | `http://localhost:13000` |
| Mock Open-Meteo | `http://localhost:18090` |

The mock weather service makes acceptance tests reproducible. Remove the
`OPEN_METEO_URL` override to exercise the public Open-Meteo endpoint. OpenSky
credentials remain local secrets and are only used when `FLIGHT_SOURCE=opensky`.

## Production nodes

| Node | Primary purpose | Scheduling |
| --- | --- | --- |
| data-1 | Kafka broker, Flink TaskManager, MinIO, query/API workloads | Normal |
| data-2 | Kafka broker, Flink TaskManager, MinIO, query/API workloads | Normal |
| quorum-1 | Kubernetes/control coordination and lightweight consensus voter | Tainted against data workloads |

The quorum VM should have at least 2 vCPU, 4 GiB RAM and 40 GiB durable disk.
The two data VMs provide processing capacity and replicated storage.

Three nodes improve consensus safety, but a service is only highly available
when it actually runs three voting members. Production deployment must use
three control/consensus voters where the chosen component supports a
controller-only member. MinIO data remains on the two data nodes and requires
a separately tested erasure/replication and restore design.

## Release strategy

CI builds immutable images once. Ansible configures hosts and applies a pinned
release; it does not build on target nodes. Stateful Flink upgrades require a
savepoint, schema compatibility check, deployment, restore, and rollback
checkpoint. The single-host Compose application role is excluded from the
cluster bootstrap playbook.

## Current boundary

The optimized dev session cluster is implemented and exercised. Production
Kubernetes application manifests, three-voter control-plane joining, storage
failure drills and VM deployment remain release gates; the presence of a
third VM alone does not satisfy them.
