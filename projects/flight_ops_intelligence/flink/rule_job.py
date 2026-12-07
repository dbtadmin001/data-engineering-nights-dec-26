"""Iteration 4 PyFlink conditional-enrichment gate."""

from __future__ import annotations

import json

from .rules import (
    RuleEvaluationError,
    attach_rule_decision,
    evaluate_low_altitude_rule,
    rule_failure_record,
)
from .settings import FlinkSettings
from .runtime import configure_execution, create_stream_environment


def build_rule_job(settings: FlinkSettings):
    from pyflink.common import Configuration, Types, WatermarkStrategy
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream import OutputTag, ProcessFunction, StreamExecutionEnvironment
    from pyflink.datastream.connectors.base import DeliveryGuarantee
    from pyflink.datastream.connectors.kafka import (
        KafkaOffsetResetStrategy,
        KafkaOffsetsInitializer,
        KafkaRecordSerializationSchema,
        KafkaSink,
        KafkaSource,
    )

    not_required_output = OutputTag("enrichment-not-required", Types.STRING())
    failure_output = OutputTag("rule-evaluation-failures", Types.STRING())

    class RuleGateFunction(ProcessFunction):
        def open(self, runtime_context) -> None:
            metrics = runtime_context.get_metrics_group()
            self.evaluated = metrics.counter("events_evaluated")
            self.required = metrics.counter("enrichment_required_events")
            self.not_required = metrics.counter("not_required_events")
            self.failures = metrics.counter("rule_evaluation_failures")
            self.reason_below = metrics.counter("reason_altitude_below_threshold")
            self.reason_above = metrics.counter("reason_altitude_at_or_above_threshold")
            self.reason_ground = metrics.counter("reason_on_ground_excluded")

        def process_element(self, value: str, ctx: ProcessFunction.Context):
            event = None
            try:
                event = json.loads(value)
                if not isinstance(event, dict):
                    raise RuleEvaluationError("EVENT_NOT_OBJECT", "unique event must be a JSON object")
                decision = evaluate_low_altitude_rule(
                    event,
                    settings.altitude_threshold_feet,
                    settings.enrich_on_ground,
                )
                routed = json.dumps(
                    attach_rule_decision(event, decision),
                    separators=(",", ":"),
                    sort_keys=True,
                )
                self.evaluated.inc()
                {
                    "ALTITUDE_BELOW_THRESHOLD": self.reason_below,
                    "ALTITUDE_AT_OR_ABOVE_THRESHOLD": self.reason_above,
                    "ON_GROUND_EXCLUDED": self.reason_ground,
                }[decision.reason_code].inc()
                if decision.enrichment_required:
                    self.required.inc()
                    yield routed
                else:
                    self.not_required.inc()
                    yield not_required_output, routed
            except (json.JSONDecodeError, RuleEvaluationError, TypeError, ValueError) as error:
                self.failures.inc()
                classified = (
                    error
                    if isinstance(error, RuleEvaluationError)
                    else RuleEvaluationError("MALFORMED_UNIQUE_EVENT", str(error))
                )
                yield failure_output, rule_failure_record(event, classified)

    configuration = Configuration()
    if settings.connector_jar:
        configuration.set_string("pipeline.jars", settings.connector_jar)
    configure_execution(configuration, settings.checkpoint_storage)
    environment = create_stream_environment(configuration)
    environment.enable_checkpointing(settings.checkpoint_interval_ms)
    checkpoint = environment.get_checkpoint_config()
    checkpoint.set_checkpoint_timeout(settings.checkpoint_timeout_ms)
    checkpoint.set_min_pause_between_checkpoints(settings.checkpoint_min_pause_ms)
    checkpoint.set_max_concurrent_checkpoints(settings.checkpoint_max_concurrent)
    checkpoint.set_tolerable_checkpoint_failure_number(settings.checkpoint_tolerable_failures)
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(settings.brokers)
        .set_topics(settings.unique_topic)
        .set_group_id(f"{settings.consumer_group}-conditional-gate")
        .set_starting_offsets(KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST))
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    stream = environment.from_source(source, WatermarkStrategy.no_watermarks(), "unique-aircraft-kafka")
    required_stream = stream.process(RuleGateFunction(), output_type=Types.STRING())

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

    required_stream.sink_to(sink(settings.enrichment_required_topic)).name("enrichment-required")
    required_stream.get_side_output(not_required_output).sink_to(sink(settings.enrichment_not_required_topic)).name(
        "enrichment-not-required"
    )
    required_stream.get_side_output(failure_output).sink_to(sink(settings.quarantine_topic)).name(
        "rule-evaluation-failures"
    )
    return environment


def main() -> None:
    settings = FlinkSettings.from_environment()
    build_rule_job(settings).execute("flight-interceptor-conditional-enrichment-gate")


if __name__ == "__main__":
    main()
