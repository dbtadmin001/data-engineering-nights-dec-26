"""Iteration 5 native PyFlink async enrichment and stable-stream recombination."""

from __future__ import annotations

import asyncio
import json
import os

from .settings import FlinkSettings
from .runtime import configure_execution, create_stream_environment
from .weather import OpenMeteoClient, WeatherSettings, WeatherStatus, failure_evidence


def build_weather_job(flink_settings: FlinkSettings, weather_settings: WeatherSettings):
    from pyflink.common import Configuration, Time, Types, WatermarkStrategy
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream import AsyncDataStream, AsyncFunction, OutputTag, ProcessFunction, StreamExecutionEnvironment
    from pyflink.datastream.connectors.base import DeliveryGuarantee
    from pyflink.datastream.connectors.kafka import (
        KafkaOffsetResetStrategy, KafkaOffsetsInitializer, KafkaRecordSerializationSchema, KafkaSink, KafkaSource,
    )

    failure_output = OutputTag("weather-enrichment-failures", Types.STRING())

    class WeatherAsyncFunction(AsyncFunction):
        def open(self, runtime_context) -> None:
            self.client = OpenMeteoClient(weather_settings)

        async def async_invoke(self, value: str):
            try:
                event = json.loads(value)
                result = await self.client.enrich(event)
            except Exception as error:  # provider defects must not lose the source event
                event = json.loads(value) if value.startswith("{") else {"raw_payload": value}
                result = await OpenMeteoClient(weather_settings).enrich(
                    {**event, "weather_enrichment_required": True, "latitude": None, "longitude": None}
                )
                result["weather_enrichment"]["failure_message"] = str(error)
            return [json.dumps(result, separators=(",", ":"), sort_keys=True)]

        async def timeout(self, value: str):
            event = json.loads(value)
            from .weather import attach_weather
            result = attach_weather(
                event, WeatherStatus.TIMEOUT, failure_message="Flink async operator timeout",
                attempts=weather_settings.max_attempts,
            )
            return [json.dumps(result, separators=(",", ":"), sort_keys=True)]

        def close(self) -> None:
            try:
                loop = asyncio.get_event_loop()
                if loop.is_running():
                    loop.create_task(self.client.close())
                else:
                    loop.run_until_complete(self.client.close())
            except RuntimeError:
                asyncio.run(self.client.close())

    class FailureRouter(ProcessFunction):
        def open(self, runtime_context) -> None:
            metrics = runtime_context.get_metrics_group()
            self.success = metrics.counter("successful_enrichments")
            self.failures = metrics.counter("enrichment_failures")
            self.bypassed = metrics.counter("bypassed_not_required_events")

        def process_element(self, value: str, ctx: ProcessFunction.Context):
            event = json.loads(value)
            status = event["weather_enrichment_status"]
            if status == WeatherStatus.SUCCESS:
                self.success.inc()
            elif status == WeatherStatus.NOT_REQUIRED:
                self.bypassed.inc()
            else:
                self.failures.inc()
                yield failure_output, json.dumps(
                    failure_evidence(event), separators=(",", ":"), sort_keys=True
                )
            yield value

    configuration = Configuration()
    if flink_settings.connector_jar:
        configuration.set_string("pipeline.jars", flink_settings.connector_jar)
    configure_execution(configuration, flink_settings.checkpoint_storage)
    env = create_stream_environment(configuration)
    env.enable_checkpointing(flink_settings.checkpoint_interval_ms)
    checkpoint = env.get_checkpoint_config()
    checkpoint.set_checkpoint_timeout(flink_settings.checkpoint_timeout_ms)
    checkpoint.set_min_pause_between_checkpoints(flink_settings.checkpoint_min_pause_ms)
    checkpoint.set_max_concurrent_checkpoints(flink_settings.checkpoint_max_concurrent)
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(flink_settings.brokers)
        .set_topics(flink_settings.enrichment_required_topic, flink_settings.enrichment_not_required_topic)
        .set_group_id(f"{flink_settings.consumer_group}-weather-enrichment")
        .set_starting_offsets(KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST))
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    inputs = env.from_source(source, WatermarkStrategy.no_watermarks(), "rule-outcomes-kafka")
    enriched = AsyncDataStream.unordered_wait(
        inputs,
        WeatherAsyncFunction(),
        Time.milliseconds(int(weather_settings.timeout_seconds * weather_settings.max_attempts * 2000)),
        weather_settings.async_capacity,
        output_type=Types.STRING(),
    )
    routed = enriched.process(FailureRouter(), output_type=Types.STRING())

    def sink(topic: str):
        serializer = (
            KafkaRecordSerializationSchema.builder().set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema()).build()
        )
        return (
            KafkaSink.builder().set_bootstrap_servers(flink_settings.brokers).set_record_serializer(serializer)
            .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE).build()
        )

    output_topic = os.getenv("KAFKA_ENRICHED_TOPIC", "aviation.aircraft.enriched")
    failure_topic = os.getenv("KAFKA_ENRICHMENT_FAILURE_TOPIC", "aviation.aircraft.enrichment_failures")
    routed.sink_to(sink(output_topic)).name("stable-enriched-events")
    routed.get_side_output(failure_output).sink_to(sink(failure_topic)).name("weather-failure-evidence")
    return env


def main() -> None:
    build_weather_job(FlinkSettings.from_environment(), WeatherSettings.from_environment()).execute(
        "flight-interceptor-open-meteo-enrichment"
    )


if __name__ == "__main__":
    main()
