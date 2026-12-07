"""Canonical, versioned aircraft-position event contract."""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any

METERS_TO_FEET = 3.280839895013123


class EventValidationError(ValueError):
    """A source observation cannot form a valid canonical event."""


def utc_datetime(value: datetime | int | float | str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, (int, float)):
        parsed = datetime.fromtimestamp(value, tz=UTC)
    elif isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise EventValidationError("timestamp must be datetime, Unix seconds, or ISO-8601 text")
    if parsed.tzinfo is None:
        raise EventValidationError("timestamp must include a timezone")
    return parsed.astimezone(UTC)


def event_identifier(aircraft_id: str, event_time: datetime | None, source_fingerprint: str) -> str:
    """Stable ID: duplicate observations produce the same SHA-256 identifier.

    If source time is absent, the stable raw-record fingerprint replaces it.
    Incomplete records still require an aircraft identifier and fingerprint.
    """
    identity_time = event_time.isoformat() if event_time else f"missing:{source_fingerprint}"
    material = f"v1|{aircraft_id.strip().lower()}|{identity_time}|{source_fingerprint}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class CanonicalFlightEvent:
    schema_version: int
    event_id: str
    event_type: str
    source: str
    aircraft_id: str
    callsign: str | None
    event_time: datetime
    ingested_at: datetime
    latitude: float
    longitude: float
    altitude_meters: float | None
    altitude_feet: float | None
    velocity_mps: float | None
    heading_degrees: float | None
    on_ground: bool
    source_metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.schema_version != 1:
            raise EventValidationError("schema_version must be 1")
        if self.event_type != "AIRCRAFT_POSITION":
            raise EventValidationError("event_type must be AIRCRAFT_POSITION")
        if self.source not in {"opensky", "simulator"}:
            raise EventValidationError("source must be opensky or simulator")
        if not self.aircraft_id.strip():
            raise EventValidationError("aircraft_id is required")
        if not -90 <= self.latitude <= 90:
            raise EventValidationError("latitude must be between -90 and 90")
        if not -180 <= self.longitude <= 180:
            raise EventValidationError("longitude must be between -180 and 180")
        if self.heading_degrees is not None and not 0 <= self.heading_degrees < 360:
            raise EventValidationError("heading_degrees must be in [0, 360)")
        object.__setattr__(self, "event_time", utc_datetime(self.event_time))
        object.__setattr__(self, "ingested_at", utc_datetime(self.ingested_at))

    @property
    def kafka_key(self) -> str:
        return self.aircraft_id

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["event_time"] = self.event_time.isoformat().replace("+00:00", "Z")
        payload["ingested_at"] = self.ingested_at.isoformat().replace("+00:00", "Z")
        return payload

    def to_json(self) -> bytes:
        return json.dumps(self.to_dict(), separators=(",", ":"), sort_keys=True).encode("utf-8")

    @classmethod
    def from_json(cls, value: bytes | str) -> CanonicalFlightEvent:
        payload = json.loads(value)
        payload["event_time"] = utc_datetime(payload["event_time"])
        payload["ingested_at"] = utc_datetime(payload["ingested_at"])
        return cls(**payload)
