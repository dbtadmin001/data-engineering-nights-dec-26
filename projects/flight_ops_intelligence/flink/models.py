"""Iteration 2 result and quarantine contracts."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any


@dataclass(frozen=True)
class KafkaRecordMetadata:
    topic: str
    partition: int
    offset: int
    received_at: datetime


@dataclass(frozen=True)
class ProcessingFailure:
    error_category: str
    error_code: str
    error_message: str
    pipeline_stage: str
    raw_payload: str
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    kafka_received_at: str
    event_id: str | None
    aircraft_id: str | None
    quarantined_at: str
    pipeline_version: str

    def to_json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"), sort_keys=True)


@dataclass(frozen=True)
class ClassificationResult:
    route: str
    payload: dict[str, Any] | ProcessingFailure

    def wire_value(self) -> str:
        marker = "V" if self.route == "valid" else "Q"
        body = (
            json.dumps(self.payload, separators=(",", ":"), sort_keys=True)
            if isinstance(self.payload, dict)
            else self.payload.to_json()
        )
        return f"{marker}\t{body}"


def utc_now_text() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")
