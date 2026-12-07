"""Explicit Iceberg table schemas; JSON is retained only for bounded metadata."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Field:
    field_id: int
    name: str
    iceberg_type: str
    required: bool = False


ENRICHED_FIELDS = (
    Field(1, "event_id", "string", True),
    Field(2, "aircraft_id", "string", True),
    Field(3, "event_type", "string"),
    Field(4, "source", "string"),
    Field(5, "callsign", "string"),
    Field(6, "event_time", "timestamptz", True),
    Field(7, "ingested_at", "timestamptz"),
    Field(8, "flink_processed_at", "timestamptz"),
    Field(9, "latitude", "double"),
    Field(10, "longitude", "double"),
    Field(11, "altitude_meters", "double"),
    Field(12, "altitude_feet", "double"),
    Field(13, "on_ground", "boolean"),
    Field(14, "velocity_mps", "double"),
    Field(15, "rule_id", "string"),
    Field(16, "rule_version", "string"),
    Field(17, "rule_reason", "string"),
    Field(18, "rule_threshold_feet", "double"),
    Field(19, "weather_enrichment_required", "boolean"),
    Field(20, "weather_enrichment_status", "string", True),
    Field(21, "weather_provider", "string"),
    Field(22, "weather_request_time", "timestamptz"),
    Field(23, "weather_response_time", "timestamptz"),
    Field(24, "weather_observation_time", "timestamptz"),
    Field(25, "wind_speed", "double"),
    Field(26, "wind_speed_unit", "string"),
    Field(27, "wind_direction_degrees", "double"),
    Field(28, "weather_code", "int"),
    Field(29, "weather_latency_ms", "double"),
    Field(30, "weather_failure_code", "string"),
    Field(31, "weather_failure_message", "string"),
    Field(32, "weather_attempt_count", "int"),
    Field(33, "weather_cache_hit", "boolean"),
    Field(34, "nearest_airport_id", "string"),
    Field(35, "nearest_airport_code", "string"),
    Field(36, "nearest_airport_name", "string"),
    Field(37, "nearest_airport_distance_km", "double"),
    Field(38, "airport_match_status", "string"),
    Field(39, "airport_reference_version", "string"),
    Field(40, "pipeline_version", "string"),
    Field(41, "schema_version", "int"),
    Field(42, "environment", "string"),
    Field(43, "source_metadata_json", "string"),
    Field(44, "persisted_at", "timestamptz", True),
    Field(45, "nearest_airport_type", "string"),
    Field(46, "airport_matching_method", "string"),
    Field(47, "airport_match_timestamp", "timestamptz"),
    Field(48, "airport_candidates_examined", "int"),
    Field(49, "airport_matching_latency_ms", "double"),
)

QUARANTINE_FIELDS = (
    Field(1, "event_id", "string"),
    Field(2, "aircraft_id", "string"),
    Field(3, "event_time", "timestamptz"),
    Field(4, "raw_payload", "string"),
    Field(5, "source_topic", "string"),
    Field(6, "kafka_partition", "int"),
    Field(7, "kafka_offset", "long"),
    Field(8, "error_stage", "string", True),
    Field(9, "error_category", "string", True),
    Field(10, "error_code", "string", True),
    Field(11, "error_message", "string"),
    Field(12, "quarantined_at", "timestamptz", True),
    Field(13, "pipeline_version", "string"),
)

FAILURE_FIELDS = (
    Field(1, "event_id", "string", True),
    Field(2, "aircraft_id", "string"),
    Field(3, "event_time", "timestamptz", True),
    Field(4, "provider", "string", True),
    Field(5, "request_latitude", "double"),
    Field(6, "request_longitude", "double"),
    Field(7, "status", "string", True),
    Field(8, "attempts", "int"),
    Field(9, "failure_code", "string"),
    Field(10, "failure_message", "string"),
    Field(11, "first_request_time", "timestamptz"),
    Field(12, "final_failure_time", "timestamptz", True),
    Field(13, "pipeline_version", "string"),
)


TABLE_FIELDS = {
    "flight_events_enriched": ENRICHED_FIELDS,
    "flight_events_quarantine": QUARANTINE_FIELDS,
    "flight_enrichment_failures": FAILURE_FIELDS,
}
