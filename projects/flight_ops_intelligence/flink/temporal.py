"""Pure event-time classification and audit record construction."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from projects.flight_ops_intelligence.modules.canonical import utc_datetime

MIN_WATERMARK = -(2**63)
EVENT_TIME_PIPELINE_VERSION = "3.0.0"


class TemporalValidationError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class TemporalDecision:
    classification: str
    event_timestamp_ms: int
    current_watermark_ms: int
    lateness_ms: int


def event_timestamp_ms(event: dict[str, Any]) -> int:
    if not event.get("event_time"):
        raise TemporalValidationError("MISSING_EVENT_TIME", "event_time is required")
    try:
        parsed = utc_datetime(event["event_time"])
    except (ValueError, TypeError) as error:
        raise TemporalValidationError("MALFORMED_EVENT_TIME", str(error)) from error
    return int(parsed.timestamp() * 1000)


def deduplication_key(event: dict[str, Any]) -> str:
    key = str(event.get("event_id") or "").strip()
    if not key:
        raise TemporalValidationError("MISSING_EVENT_ID", "event_id is required for deduplication")
    return key


def classify_event_time(
    event_timestamp: int,
    processing_timestamp: int,
    watermark: int,
    max_out_of_order_ms: int,
    max_age_ms: int,
    future_skew_ms: int,
) -> TemporalDecision:
    age = processing_timestamp - event_timestamp
    if event_timestamp > processing_timestamp + future_skew_ms:
        return TemporalDecision("FUTURE_DATED", event_timestamp, watermark, 0)
    if age > max_age_ms:
        return TemporalDecision("STALE", event_timestamp, watermark, age - max_age_ms)
    if watermark != MIN_WATERMARK and event_timestamp <= watermark:
        return TemporalDecision("LATE", event_timestamp, watermark, watermark - event_timestamp)
    approximate_max_seen = watermark + max_out_of_order_ms if watermark != MIN_WATERMARK else event_timestamp
    if event_timestamp < approximate_max_seen:
        return TemporalDecision("OUT_OF_ORDER_ACCEPTED", event_timestamp, watermark, 0)
    return TemporalDecision("ON_TIME", event_timestamp, watermark, 0)


def late_event_record(
    event: dict[str, Any] | None,
    decision: TemporalDecision | None,
    classification: str,
    processing_timestamp_ms: int,
    error: str | None = None,
) -> str:
    record = {
        "classification": classification,
        "event": event,
        "event_timestamp": (
            datetime.fromtimestamp(decision.event_timestamp_ms / 1000, tz=UTC).isoformat().replace("+00:00", "Z")
            if decision
            else None
        ),
        "current_watermark_ms": decision.current_watermark_ms if decision else None,
        "lateness_ms": decision.lateness_ms if decision else None,
        "processing_timestamp": datetime.fromtimestamp(processing_timestamp_ms / 1000, tz=UTC)
        .isoformat()
        .replace("+00:00", "Z"),
        "pipeline_version": EVENT_TIME_PIPELINE_VERSION,
        "error": error,
    }
    return json.dumps(record, separators=(",", ":"), sort_keys=True)


def duplicate_event_record(event: dict[str, Any], first_seen_ms: int, duplicate_seen_ms: int) -> str:
    record = {
        "event_id": event["event_id"],
        "aircraft_id": event.get("aircraft_id"),
        "event_time": event.get("event_time"),
        "first_seen_at": datetime.fromtimestamp(first_seen_ms / 1000, tz=UTC).isoformat().replace("+00:00", "Z"),
        "duplicate_seen_at": datetime.fromtimestamp(duplicate_seen_ms / 1000, tz=UTC)
        .isoformat()
        .replace("+00:00", "Z"),
        "pipeline_version": EVENT_TIME_PIPELINE_VERSION,
    }
    return json.dumps(record, separators=(",", ":"), sort_keys=True)
