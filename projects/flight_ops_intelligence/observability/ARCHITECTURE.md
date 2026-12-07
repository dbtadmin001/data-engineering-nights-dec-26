# Observability Architecture and Catalogue

## Ownership

| Evidence | Owner | System |
|---|---|---|
| Application and platform metrics | Data platform operations | Prometheus |
| Engineering visualization | Data platform operations | Grafana |
| Container logs | Service owner; platform retains seven days | Promtail and Loki |
| Event lineage | Flight pipeline owner | Iceberg evidence view and FastAPI trace |
| Alerts | On-call data platform engineer | Prometheus rules |
| User operations and analytics | Flight operations users | React dashboard |

The React dashboard is not an infrastructure monitoring tool. Grafana is not an
operational flight-analysis interface.

There is correlation through `event_id`, `aircraft_id`, processing timestamps,
pipeline/schema versions, and HTTP correlation IDs. This is event lineage and
log correlation—not complete distributed tracing. OpenTelemetry is deferred
until the deployed synchronous service boundaries can be measured.

## Metric catalogue

| Component | Evidence available | Known gaps |
|---|---|---|
| Producer | JSON summary: polls, source records, canonical records, invalid records, publish success/failure | No long-lived scrape endpoint or poll/publish histogram |
| Redpanda/Kafka | Native public Prometheus metrics: health, requests, rates, partitions, lag, disk | Metric names must be confirmed against pinned image |
| Flink jobs | In-code counters, checkpoint configuration, persisted error streams | Python job containers expose no Prometheus reporter/REST JobManager metrics |
| Weather enrichment | In-code requests, retries, timeout, cache, circuit and latency counters; persisted hourly analytics | In-process counters are not scrapeable |
| Iceberg REST | Blackbox availability and logs | No request/commit histogram exported by fixture |
| MinIO | Native cluster Prometheus endpoint plus blackbox health | Single-node deployment has no meaningful replication signal |
| Trino | Availability plus API-observed query count, duration, rows, timeout and concurrency | `/v1/info` is not a Prometheus endpoint; no JMX exporter yet |
| FastAPI | `/metrics` request, status, duration sum, cache, readiness, Trino workload and result metrics | Histograms are not yet available |
| Dashboard | Console latency/error evidence and visible stale/degraded state | No centralized browser telemetry receiver |

Metrics never contain event or aircraft identifiers. Logs may contain those
identifiers only where event processing applies and must never contain secrets,
tokens, credentials, or full external-provider responses.

## Dashboard catalogue

- Flight Platform Overview: availability, API rate, Kafka ingress.
- Flight Kafka: consumer lag, partition health, storage.
- Flight Flink: job/operator/checkpoint/backpressure panels, explicitly empty
  until a reporter exists.
- Flight Enrichment: selection, success/failure, latency, saturation, cache,
  circuit state.
- Flight Lakehouse: catalog/MinIO/Trino availability, storage, API query load.
- Flight API and Dashboard: availability, status codes, Trino timeouts/results.

## Initial SLIs and development objectives

| SLI | Definition | Initial development target |
|---|---|---|
| Ingestion availability | successful polling intervals / expected intervals | ≥99% over 1 hour |
| Processing freshness | now − latest persisted event time | <120 seconds for 99% of observations |
| Enrichment success | successful required enrichments / required enrichments | ≥95% over 15 minutes |
| Processing latency | persisted timestamp − ingested timestamp | p95 <10 seconds |
| End-to-end latency | query-visible timestamp − source event timestamp | p95 <30 seconds |
| Query availability | non-5xx valid API requests / valid API requests | ≥99% over 1 hour |

`NOT_REQUIRED` is excluded from both enrichment numerator and denominator.
These are learning-platform tuning targets, not certified production SLOs.

## Alert catalogue and tuning

Rules live in `platforms/onprem/observability/alerts.yml`. Every alert supplies
severity, likely impact, first investigation action, and a runbook identifier.
Initial thresholds require at least seven days of baseline collection before
promotion. Tune using p95 normal behavior plus operational headroom; do not
silence a noisy alert without recording why.

Availability and API/Kafka/MinIO alerts are executable today. Flink,
enrichment, freshness, and Iceberg-commit alert expressions must be enabled only
after their missing scrape metrics are implemented.
