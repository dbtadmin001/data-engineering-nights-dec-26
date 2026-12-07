# Flight Operations Intelligence

This is the on-premises reference project. Its runtime is defined in the root Compose file: event producer, Kafka-compatible transport, Flink processing, Iceberg/MinIO storage, Trino, API, dashboard, and observability services.

Before a deployment, run `./scripts/onprem-preflight.ps1`. The missing runtime implementation and container assets must be restored from the authoritative Git repository before this stack can be built or deployed.

dbt Core runs as the final bounded job in the on-prem Compose stack. It uses dbt-duckdb and DuckDB's `httpfs` extension to read validated event objects from MinIO and materialize the `flight_event_summary` analytics mart in the `dbt-data` volume.
