"""Iteration 7 broadcast-state nearest-airport enrichment."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime

from projects.flight_ops_intelligence.airports.reference import (
    MatchPolicy,
    airport_from_dict,
    attach_match,
    candidate_cell_keys,
    nearest_airport,
)

from .settings import FlinkSettings
from .runtime import configure_execution, create_stream_environment


def build_airport_job(settings: FlinkSettings, policy: MatchPolicy):
    from pyflink.common import Configuration, Types, WatermarkStrategy
    from pyflink.common.serialization import SimpleStringSchema
    from pyflink.datastream import BroadcastProcessFunction, StreamExecutionEnvironment
    from pyflink.datastream.state import MapStateDescriptor
    from pyflink.datastream.connectors.base import DeliveryGuarantee
    from pyflink.datastream.connectors.kafka import (
        KafkaOffsetResetStrategy, KafkaOffsetsInitializer, KafkaRecordSerializationSchema, KafkaSink, KafkaSource,
    )

    descriptor = MapStateDescriptor("airport-grid-reference", Types.STRING(), Types.STRING())

    class AirportBroadcastFunction(BroadcastProcessFunction):
        def open(self, runtime_context) -> None:
            # Broadcast state stores JSON so it remains checkpointable. Keep a
            # subtask-local decoded-cell cache for the hot path; otherwise every
            # aircraft reparses and reconstructs the same nearby airports.
            self.cell_cache = {}
            metrics = runtime_context.get_metrics_group()
            self.events = metrics.counter("airport_events_evaluated")
            self.matched = metrics.counter("airport_matches")
            self.no_match = metrics.counter("airport_no_matches")
            self.candidates = metrics.counter("airport_candidates_examined")
            self.reference_updates = metrics.counter("airport_reference_updates")
            self.invalid_locations = metrics.counter("airport_invalid_locations")

        def process_broadcast_element(self, value: str, ctx: BroadcastProcessFunction.Context):
            update = json.loads(value)
            state = ctx.get_broadcast_state(descriptor)
            operation = update["operation"]
            if operation == "UPSERT_CELL":
                cache_key = f"{update['version']}:{update['cell']}"
                state.put(cache_key, value)
                self.cell_cache.pop(cache_key, None)
                self.reference_updates.inc()
            elif operation == "DELETE_CELL":
                state.remove(update["key"])
                self.cell_cache.pop(update["key"], None)
            elif operation == "SNAPSHOT_END":
                state.put("__active_version__", update["version"])
                state.put("__record_count__", str(update["record_count"]))
                state.put("__cell_count__", str(update["cell_count"]))
                active_prefix = f"{update['version']}:"
                self.cell_cache = {
                    key: airports
                    for key, airports in self.cell_cache.items()
                    if key.startswith(active_prefix)
                }

        def process_element(self, value: str, ctx: BroadcastProcessFunction.ReadOnlyContext):
            started = datetime.now(UTC)
            event = json.loads(value)
            state = ctx.get_broadcast_state(descriptor)
            active_version = state.get("__active_version__")
            grid = {}
            if active_version:
                try:
                    keys = candidate_cell_keys(float(event["latitude"]), float(event["longitude"]), policy)
                except (KeyError, TypeError, ValueError):
                    keys = set()
                for cell in keys:
                    cache_key = f"{active_version}:{cell}"
                    airports = self.cell_cache.get(cache_key)
                    if airports is not None:
                        grid[cell] = airports
                        continue
                    encoded = state.get(cache_key)
                    if encoded:
                        update = json.loads(encoded)
                        airports = tuple(airport_from_dict(item) for item in update["airports"])
                        self.cell_cache[cache_key] = airports
                        grid[cell] = airports
            result = nearest_airport(event.get("latitude"), event.get("longitude"), grid, policy)
            # Empty relevant cells do not mean the full reference is unavailable.
            if active_version and result.status == "REFERENCE_UNAVAILABLE":
                from projects.flight_ops_intelligence.airports.reference import MatchResult
                result = MatchResult("NO_CANDIDATE", None, None, 0)
            self.events.inc()
            self.candidates.inc(result.candidates_examined)
            if result.status == "MATCHED":
                self.matched.inc()
            else:
                self.no_match.inc()
                if result.status == "INVALID_LOCATION":
                    self.invalid_locations.inc()
            output = attach_match(event, result)
            output["airport_enrichment"]["reference_version_evaluated"] = active_version
            output["airport_enrichment"]["matching_latency_ms"] = round(
                (datetime.now(UTC) - started).total_seconds() * 1000, 3
            )
            yield json.dumps(output, separators=(",", ":"), sort_keys=True)

    configuration = Configuration()
    if settings.connector_jar:
        configuration.set_string("pipeline.jars", settings.connector_jar)
    configure_execution(configuration, settings.checkpoint_storage)
    env = create_stream_environment(configuration)
    env.enable_checkpointing(settings.checkpoint_interval_ms)
    checkpoint = env.get_checkpoint_config()
    checkpoint.set_checkpoint_timeout(settings.checkpoint_timeout_ms)

    def source(topic: str, group_suffix: str, rebuild_from_earliest: bool = False):
        offsets = (
            KafkaOffsetsInitializer.earliest()
            if rebuild_from_earliest
            else KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST)
        )
        return (
            KafkaSource.builder().set_bootstrap_servers(settings.brokers).set_topics(topic)
            .set_group_id(f"{settings.consumer_group}-{group_suffix}")
            .set_starting_offsets(offsets)
            .set_value_only_deserializer(SimpleStringSchema()).build()
        )

    input_topic = os.getenv("KAFKA_ENRICHED_TOPIC", "aviation.aircraft.enriched")
    reference_topic = os.getenv("KAFKA_AIRPORT_REFERENCE_TOPIC", "aviation.reference.airports")
    output_topic = os.getenv("KAFKA_AIRPORT_ENRICHED_TOPIC", "aviation.aircraft.airport_enriched")
    events = env.from_source(source(input_topic, "airport-events"), WatermarkStrategy.no_watermarks(), "enriched-events")
    references = env.from_source(
        source(reference_topic, "airport-reference", rebuild_from_earliest=True),
        WatermarkStrategy.no_watermarks(),
        "airport-reference",
    ).broadcast(descriptor)
    enriched = events.connect(references).process(AirportBroadcastFunction(), output_type=Types.STRING())
    serializer = (
        KafkaRecordSerializationSchema.builder().set_topic(output_topic)
        .set_value_serialization_schema(SimpleStringSchema()).build()
    )
    sink = (
        KafkaSink.builder().set_bootstrap_servers(settings.brokers).set_record_serializer(serializer)
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE).build()
    )
    enriched.sink_to(sink).name("airport-enriched-events")
    return env


def main() -> None:
    policy = MatchPolicy(
        cell_size_degrees=float(os.getenv("AIRPORT_GRID_CELL_DEGREES", "1")),
        maximum_distance_km=float(os.getenv("AIRPORT_MAX_MATCH_DISTANCE_KM", "250")),
        eligible_types=tuple(
            item.strip()
            for item in os.getenv("AIRPORT_ELIGIBLE_TYPES", "large_airport,medium_airport,small_airport").split(",")
            if item.strip()
        ),
    )
    build_airport_job(FlinkSettings.from_environment(), policy).execute("flight-interceptor-airport-enrichment")


if __name__ == "__main__":
    main()
