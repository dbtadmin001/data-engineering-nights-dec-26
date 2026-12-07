"""PyFlink Kafka validation job using connector metadata for quarantine."""

from __future__ import annotations

from datetime import UTC, datetime
import os

from .models import KafkaRecordMetadata
from .settings import FlinkSettings
from .validation import classify_record
from .runtime import configure_execution, create_stream_environment


def _sql_text(value: str) -> str:
    return value.replace("'", "''")


def build_job(settings: FlinkSettings):
    from pyflink.common import Configuration
    from pyflink.datastream import CheckpointingMode, StreamExecutionEnvironment
    from pyflink.table import DataTypes, StreamTableEnvironment
    from pyflink.table.udf import udf

    configuration = Configuration()
    if settings.connector_jar:
        configuration.set_string("pipeline.jars", settings.connector_jar)
    environment = create_stream_environment(configuration)
    environment.enable_checkpointing(settings.checkpoint_interval_ms, CheckpointingMode.EXACTLY_ONCE)
    checkpoint = environment.get_checkpoint_config()
    checkpoint.set_checkpoint_timeout(settings.checkpoint_timeout_ms)
    checkpoint.set_min_pause_between_checkpoints(settings.checkpoint_min_pause_ms)
    checkpoint.set_max_concurrent_checkpoints(settings.checkpoint_max_concurrent)
    checkpoint.set_tolerable_checkpoint_failure_number(settings.checkpoint_tolerable_failures)
    configure_execution(configuration, settings.checkpoint_storage)
    environment.configure(configuration)
    table_environment = StreamTableEnvironment.create(environment)

    @udf(result_type=DataTypes.STRING(), input_types=[DataTypes.BYTES(), DataTypes.STRING(), DataTypes.INT(), DataTypes.BIGINT()])
    def classify(raw_value, topic, partition, offset):
        metadata = KafkaRecordMetadata(topic, partition, offset, datetime.now(UTC))
        return classify_record(raw_value, metadata, settings.environment).wire_value()

    table_environment.create_temporary_function("classify_flight_event", classify)
    brokers = _sql_text(settings.brokers)
    table_environment.execute_sql(
        f"""
        CREATE TABLE raw_aircraft_events (
          raw_value BYTES,
          kafka_topic STRING METADATA FROM 'topic' VIRTUAL,
          kafka_partition INT METADATA FROM 'partition' VIRTUAL,
          kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL
        ) WITH (
          'connector' = 'kafka',
          'topic' = '{_sql_text(settings.raw_topic)}',
          'properties.bootstrap.servers' = '{brokers}',
          'properties.group.id' = '{_sql_text(settings.consumer_group)}',
          'scan.startup.mode' = '{settings.startup_mode}',
          'format' = 'raw'
        )
        """
    )
    table_environment.execute_sql(
        f"""
        CREATE TABLE routed_aircraft_events (
          target_topic STRING METADATA FROM 'topic',
          payload STRING
        ) WITH (
          'connector' = 'kafka',
          'topic' = '{_sql_text(settings.valid_topic)};{_sql_text(settings.quarantine_topic)}',
          'properties.bootstrap.servers' = '{brokers}',
          'format' = 'raw',
          'sink.delivery-guarantee' = 'at-least-once'
        )
        """
    )
    classified = """
      SELECT classify_flight_event(raw_value, kafka_topic, kafka_partition, kafka_offset) AS classified_value
      FROM raw_aircraft_events
    """
    return table_environment.execute_sql(
        f"""
        INSERT INTO routed_aircraft_events
        SELECT
          CASE
            WHEN SUBSTRING(classified_value, 1, 1) = 'V' THEN '{_sql_text(settings.valid_topic)}'
            ELSE '{_sql_text(settings.quarantine_topic)}'
          END,
          SUBSTRING(classified_value, 3)
        FROM ({classified})
        """
    )


def main() -> None:
    result = build_job(FlinkSettings.from_environment())
    if os.getenv("FLINK_DETACHED_SUBMISSION", "false").lower() != "true":
        result.wait()


if __name__ == "__main__":
    main()
