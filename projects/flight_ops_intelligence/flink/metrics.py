"""Stable metric names for dashboards and alerts in later iterations."""

METRIC_NAMES = (
    "kafka_records_consumed",
    "deserialization_successes",
    "deserialization_failures",
    "valid_records",
    "invalid_records",
    "normalized_records",
    "quarantine_publish_failures",
    "records_per_second",
    "on_time_events",
    "accepted_out_of_order_events",
    "late_events",
    "stale_events",
    "future_dated_events",
    "duplicate_events",
    "unique_events",
    "deduplication_state_size",
    "watermark_lag_ms",
    "event_time_processing_delay_ms",
)


def failure_metric_name(error_code: str) -> str:
    safe = "".join(character.lower() if character.isalnum() else "_" for character in error_code)
    return f"failures_by_error_code.{safe}"
