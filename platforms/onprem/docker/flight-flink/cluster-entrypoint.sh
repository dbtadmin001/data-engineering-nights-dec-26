#!/usr/bin/env sh
set -eu

FLINK_HOME="$(python -c 'import pathlib, pyflink; print(pathlib.Path(pyflink.__file__).parent)')"
export FLINK_HOME

# Containers can be restarted without being recreated. Remove the settings this
# entrypoint owns before writing them so config.yaml remains valid across every
# restart instead of accumulating duplicate YAML keys.
sed -i \
  -e '/^jobmanager\.rpc\.address:/d' \
  -e '/^jobmanager\.bind-host:/d' \
  -e '/^rest\.address:/d' \
  -e '/^rest\.bind-address:/d' \
  -e '/^taskmanager\.bind-host:/d' \
  -e '/^taskmanager\.host:/d' \
  -e '/^taskmanager\.numberOfTaskSlots:/d' \
  -e '/^parallelism\.default:/d' \
  -e '/^jobmanager\.memory\.process\.size:/d' \
  -e '/^taskmanager\.memory\.process\.size:/d' \
  "${FLINK_HOME}/conf/config.yaml"

cat >>"${FLINK_HOME}/conf/config.yaml" <<EOF
jobmanager.rpc.address: ${FLINK_JOBMANAGER_HOST:-flight-flink-jobmanager}
jobmanager.bind-host: 0.0.0.0
rest.address: ${FLINK_JOBMANAGER_HOST:-flight-flink-jobmanager}
rest.bind-address: 0.0.0.0
taskmanager.bind-host: 0.0.0.0
taskmanager.host: ${HOSTNAME}
taskmanager.numberOfTaskSlots: ${FLINK_TASK_SLOTS:-8}
parallelism.default: ${FLINK_PARALLELISM:-3}
jobmanager.memory.process.size: ${FLINK_JOBMANAGER_MEMORY:-1024m}
taskmanager.memory.process.size: ${FLINK_TASKMANAGER_MEMORY:-2048m}
EOF

case "${1:-}" in
  jobmanager)
    exec "${FLINK_HOME}/bin/jobmanager.sh" start-foreground
    ;;
  taskmanager)
    exec "${FLINK_HOME}/bin/taskmanager.sh" start-foreground
    ;;
  submit)
    export FLINK_DETACHED_SUBMISSION=true
    target="${FLINK_REMOTE_HOST:-flight-flink-jobmanager}:${FLINK_REMOTE_PORT:-8081}"
    for module in \
      projects.flight_ops_intelligence.flink.job \
      projects.flight_ops_intelligence.flink.event_time_job \
      projects.flight_ops_intelligence.flink.rule_job \
      projects.flight_ops_intelligence.flink.airport_job
    do
      "${FLINK_HOME}/bin/flink" run --detached \
        --jobmanager "${target}" \
        --parallelism "${FLINK_PARALLELISM:-2}" \
        --pyModule "${module}"
    done
    ;;
  submit-sink)
    envsubst < /workspace/projects/flight_ops_intelligence/lakehouse/sql/stream_to_iceberg.sql.template \
      > /tmp/stream_to_iceberg.sql
    exec "${FLINK_HOME}/bin/sql-client.sh" \
      -Dexecution.target=remote \
      -Drest.address="${FLINK_REMOTE_HOST:-flight-flink-jobmanager}" \
      -Drest.port="${FLINK_REMOTE_PORT:-8081}" \
      -f /tmp/stream_to_iceberg.sql
    ;;
  submit-enriched-sink)
    # The development REST fixture uses a SQLite catalog and cannot safely
    # commit three Iceberg tables concurrently under replay load. Run the
    # user-facing enriched table as a single-writer job; audit topics remain
    # retained in Kafka for a serialized backfill job.
    envsubst < /workspace/projects/flight_ops_intelligence/lakehouse/sql/stream_to_iceberg.sql.template \
      > /tmp/stream_to_iceberg.sql
    sed '/^CREATE TEMPORARY TABLE quarantine_kafka/,$d' \
      /tmp/stream_to_iceberg.sql > /tmp/enriched_to_iceberg.sql
    awk '/^INSERT INTO flight_lakehouse/ {capture=1} capture {print} /^FROM enriched_kafka;/ {exit}' \
      /tmp/stream_to_iceberg.sql >> /tmp/enriched_to_iceberg.sql
    exec "${FLINK_HOME}/bin/sql-client.sh" \
      -Dexecution.target=remote \
      -Drest.address="${FLINK_REMOTE_HOST:-flight-flink-jobmanager}" \
      -Drest.port="${FLINK_REMOTE_PORT:-8081}" \
      -Dparallelism.default=1 \
      -f /tmp/enriched_to_iceberg.sql
    ;;
  *)
    exec "$@"
    ;;
esac
