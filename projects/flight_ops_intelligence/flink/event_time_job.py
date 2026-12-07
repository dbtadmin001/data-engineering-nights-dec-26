"""Iteration 3 PyFlink event-time and managed-state deduplication job."""

from __future__ import annotations

import json
import time
from typing import Any

from .settings import FlinkSettings
from .runtime import configure_execution, create_stream_environment
from .temporal import (
    MIN_WATERMARK,
    EVENT_TIME_PIPELINE_VERSION,
    TemporalValidationError,
    classify_event_time,
    deduplication_key,
    duplicate_event_record,
    event_timestamp_ms,
    late_event_record,
)


def prepare_event(raw: str) -> str:
    """Create a timestamp-assignable envelope without crashing on bad input."""
    fallback_ms = int(time.time() * 1000)
    try:
        event = json.loads(raw)
        if not isinstance(event, dict):
            raise TemporalValidationError("EVENT_NOT_OBJECT", "validated event must be a JSON object")
        timestamp_ms = event_timestamp_ms(event)
        error_code = None
        error_message = None
    except (json.JSONDecodeError, TemporalValidationError, TypeError) as error:
        event = None
        timestamp_ms = fallback_ms
        error_code = getattr(error, "code", "MALFORMED_VALID_EVENT")
        error_message = str(error)
    return json.dumps(
        {
            "event": event,
            "timestamp_ms": timestamp_ms,
            "error_code": error_code,
            "error_message": error_message,
        },
        separators=(",", ":"),
        sort_keys=True,
    )


def build_event_time_job(settings: FlinkSettings):
    from pyflink.common import Configuration, Duration, Time, Types, WatermarkStrategy
    from pyflink.common.watermark_strategy import TimestampAssigner
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream import (
        CheckpointingMode,
        KeyedProcessFunction,
        OutputTag,
        RuntimeExecutionMode,
        StreamExecutionEnvironment,
    )
    from pyflink.datastream.connectors.base import DeliveryGuarantee
    from pyflink.datastream.connectors.kafka import (
        KafkaOffsetResetStrategy,
        KafkaOffsetsInitializer,
        KafkaRecordSerializationSchema,
        KafkaSink,
        KafkaSource,
    )
    from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor

    late_output = OutputTag("late-events", Types.STRING())
    duplicate_output = OutputTag("duplicate-events", Types.STRING())

    class EnvelopeTimestampAssigner(TimestampAssigner):
        def extract_timestamp(self, value: str, record_timestamp: int) -> int:
            return int(json.loads(value)["timestamp_ms"])

    class TemporalDeduplicateFunction(KeyedProcessFunction):
        def open(self, runtime_context) -> None:
            descriptor = ValueStateDescriptor("first-seen-processing-time", Types.LONG())
            ttl = (
                StateTtlConfig.new_builder(Time.seconds(settings.deduplication_ttl_seconds))
                .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build()
            )
            descriptor.enable_time_to_live(ttl)
            self.first_seen = runtime_context.get_state(descriptor)
            metrics = runtime_context.get_metrics_group()
            self.on_time = metrics.counter("on_time_events")
            self.out_of_order = metrics.counter("accepted_out_of_order_events")
            self.late = metrics.counter("late_events")
            self.stale = metrics.counter("stale_events")
            self.future = metrics.counter("future_dated_events")
            self.duplicates = metrics.counter("duplicate_events")
            self.unique = metrics.counter("unique_events")

        def process_element(self, value: str, ctx: KeyedProcessFunction.Context):
            envelope: dict[str, Any] = json.loads(value)
            event = envelope["event"]
            processing_ms = ctx.timer_service().current_processing_time()
            watermark = ctx.timer_service().current_watermark()
            if envelope["error_code"]:
                self.late.inc()
                yield (
                    late_output,
                    late_event_record(
                        event,
                        None,
                        envelope["error_code"],
                        processing_ms,
                        envelope["error_message"],
                    ),
                )
                return
            decision = classify_event_time(
                envelope["timestamp_ms"],
                processing_ms,
                watermark,
                settings.max_out_of_order_seconds * 1000,
                settings.maximum_event_age_seconds * 1000,
                settings.maximum_future_skew_seconds * 1000,
            )
            if decision.classification in {"LATE", "STALE", "FUTURE_DATED"}:
                {"LATE": self.late, "STALE": self.stale, "FUTURE_DATED": self.future}[
                    decision.classification
                ].inc()
                yield (
                    late_output,
                    late_event_record(event, decision, decision.classification, processing_ms),
                )
                return
            if decision.classification == "OUT_OF_ORDER_ACCEPTED":
                self.out_of_order.inc()
            else:
                self.on_time.inc()
            first_seen_ms = self.first_seen.value()
            if first_seen_ms is not None:
                self.duplicates.inc()
                if settings.emit_duplicate_records:
                    yield (
                        duplicate_output,
                        duplicate_event_record(event, first_seen_ms, processing_ms),
                    )
                return
            self.first_seen.update(processing_ms)
            self.unique.inc()
            event["temporal_metadata"] = {
                "classification": decision.classification,
                "watermark_ms": watermark if watermark != MIN_WATERMARK else None,
                "deduplication_ttl_seconds": settings.deduplication_ttl_seconds,
                "pipeline_version": EVENT_TIME_PIPELINE_VERSION,
            }
            yield json.dumps(event, separators=(",", ":"), sort_keys=True)

    configuration = Configuration()
    if settings.connector_jar:
        configuration.set_string("pipeline.jars", settings.connector_jar)
    configure_execution(configuration, settings.checkpoint_storage, settings.state_backend)
    environment = create_stream_environment(configuration)
    environment.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    environment.enable_checkpointing(settings.checkpoint_interval_ms, CheckpointingMode.EXACTLY_ONCE)
    checkpoint = environment.get_checkpoint_config()
    checkpoint.set_checkpoint_timeout(settings.checkpoint_timeout_ms)
    checkpoint.set_min_pause_between_checkpoints(settings.checkpoint_min_pause_ms)
    checkpoint.set_max_concurrent_checkpoints(settings.checkpoint_max_concurrent)
    checkpoint.set_tolerable_checkpoint_failure_number(settings.checkpoint_tolerable_failures)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(settings.brokers)
        .set_topics(settings.valid_topic)
        .set_group_id(f"{settings.consumer_group}-event-time")
        .set_starting_offsets(
            KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST)
        )
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    watermark_strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(settings.max_out_of_order_seconds))
        .with_timestamp_assigner(EnvelopeTimestampAssigner())
        .with_idleness(Duration.of_seconds(settings.idle_source_timeout_seconds))
    )
    prepared = environment.from_source(source, WatermarkStrategy.no_watermarks(), "validated-aircraft-kafka").map(
        prepare_event, output_type=Types.STRING()
    )
    timestamped = prepared.assign_timestamps_and_watermarks(watermark_strategy)
    keyed = timestamped.key_by(
        lambda value: (
            deduplication_key(json.loads(value)["event"])
            if json.loads(value)["event"] is not None
            else f"invalid:{json.loads(value)['timestamp_ms']}"
        ),
        key_type=Types.STRING(),
    )
    unique_stream = keyed.process(TemporalDeduplicateFunction(), output_type=Types.STRING())

    def sink(topic: str):
        serializer = (
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        return (
            KafkaSink.builder()
            .set_bootstrap_servers(settings.brokers)
            .set_record_serializer(serializer)
            .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build()
        )

    unique_stream.sink_to(sink(settings.unique_topic)).name("unique-aircraft-events")
    unique_stream.get_side_output(late_output).sink_to(sink(settings.late_topic)).name("late-aircraft-events")
    unique_stream.get_side_output(duplicate_output).sink_to(sink(settings.duplicate_topic)).name(
        "duplicate-aircraft-events"
    )
    return environment


def main() -> None:
    settings = FlinkSettings.from_environment()
    build_event_time_job(settings).execute("flight-interceptor-event-time-deduplication")


if __name__ == "__main__":
    main()
