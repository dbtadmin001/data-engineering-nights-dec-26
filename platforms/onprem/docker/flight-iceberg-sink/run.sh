#!/usr/bin/env bash
set -euo pipefail

required=(ICEBERG_REST_URI ICEBERG_WAREHOUSE MINIO_ENDPOINT MINIO_ACCESS_KEY MINIO_SECRET_KEY KAFKA_BOOTSTRAP_SERVERS)
for name in "${required[@]}"; do
  if [[ -z "${!name:-}" ]]; then
    echo "missing required environment variable: ${name}" >&2
    exit 2
  fi
done

envsubst < /opt/flink/sql/stream_to_iceberg.sql.template > /tmp/stream_to_iceberg.sql
exec /opt/flink/bin/sql-client.sh -f /tmp/stream_to_iceberg.sql
