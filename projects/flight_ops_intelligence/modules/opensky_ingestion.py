"""OpenSky response mapping and authenticated HTTP client."""

from __future__ import annotations

import hashlib
import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from typing import Any

from .canonical import CanonicalFlightEvent, EventValidationError, METERS_TO_FEET, event_identifier

LOGGER = logging.getLogger(__name__)
TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"


def retryable_http_status(status: int) -> bool:
    return status == 408 or status == 429 or 500 <= status < 600


def map_state_vector(
    state: list[Any],
    *,
    ingested_at: datetime | None = None,
    source: str = "opensky",
) -> CanonicalFlightEvent:
    if not isinstance(state, list) or len(state) < 17:
        raise EventValidationError("OpenSky state vector must contain at least 17 fields")
    aircraft_id = str(state[0] or "").strip().lower()
    if not aircraft_id:
        raise EventValidationError("OpenSky icao24 is required")
    if state[3] is None:
        raise EventValidationError("OpenSky time_position is required")
    if state[5] is None or state[6] is None:
        raise EventValidationError("OpenSky coordinates are required")
    raw = json.dumps(state, separators=(",", ":"), sort_keys=False)
    fingerprint = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    event_time = datetime.fromtimestamp(float(state[3]), tz=UTC)
    altitude_m = float(state[7]) if state[7] is not None else None
    now = ingested_at or datetime.now(UTC)
    return CanonicalFlightEvent(
        schema_version=1,
        event_id=event_identifier(aircraft_id, event_time, fingerprint),
        event_type="AIRCRAFT_POSITION",
        source=source,
        aircraft_id=aircraft_id,
        callsign=str(state[1]).strip() or None if state[1] is not None else None,
        event_time=event_time,
        ingested_at=now,
        latitude=float(state[6]),
        longitude=float(state[5]),
        altitude_meters=altitude_m,
        altitude_feet=altitude_m * METERS_TO_FEET if altitude_m is not None else None,
        velocity_mps=float(state[9]) if state[9] is not None else None,
        heading_degrees=float(state[10]) if state[10] is not None else None,
        on_ground=bool(state[8]),
        source_metadata={
            "last_contact": state[4],
            "origin_country": state[2],
            "geo_altitude_meters": state[13],
            "position_source": state[16],
            "raw_fingerprint": fingerprint,
        },
    )


class OpenSkyClient:
    def __init__(
        self,
        endpoint: str,
        timeout_seconds: float,
        max_retries: int,
        client_id: str | None = None,
        client_secret: str | None = None,
        token_url: str = TOKEN_URL,
    ):
        self.endpoint = endpoint
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.client_id = client_id
        self.client_secret = client_secret
        self.token_url = token_url
        self._token: str | None = None
        self._token_expires_at = 0.0

    def fetch_states(self, bounds: tuple[float, float, float, float]) -> list[list[Any]]:
        lamin, lomin, lamax, lomax = bounds
        query = urllib.parse.urlencode({"lamin": lamin, "lomin": lomin, "lamax": lamax, "lomax": lomax})
        payload = self._request_json(f"{self.endpoint}?{query}")
        states = payload.get("states")
        if states is None:
            return []
        if not isinstance(states, list):
            raise ValueError("OpenSky response 'states' must be a list or null")
        return states

    def _request_json(self, url: str) -> dict[str, Any]:
        for attempt in range(self.max_retries + 1):
            headers = {"Accept": "application/json", "User-Agent": "global-flight-interceptor/1"}
            if self.client_id and self.client_secret:
                headers["Authorization"] = f"Bearer {self._access_token()}"
            try:
                request = urllib.request.Request(url, headers=headers)
                with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                    payload = json.loads(response.read() or b"{}")
                    if not isinstance(payload, dict):
                        raise ValueError("OpenSky response must be a JSON object")
                    return payload
            except urllib.error.HTTPError as error:
                if error.code == 401 and self.client_id and attempt < self.max_retries:
                    self._token = None
                    continue
                if not retryable_http_status(error.code) or attempt >= self.max_retries:
                    raise
            except (urllib.error.URLError, TimeoutError):
                if attempt >= self.max_retries:
                    raise
            delay = min(2**attempt, 30)
            LOGGER.warning("source_retry", extra={"attempt": attempt + 1, "delay_seconds": delay})
            time.sleep(delay)
        raise RuntimeError("unreachable")

    def _access_token(self) -> str:
        if self._token and time.monotonic() < self._token_expires_at:
            return self._token
        assert self.client_id and self.client_secret
        body = urllib.parse.urlencode(
            {"grant_type": "client_credentials", "client_id": self.client_id, "client_secret": self.client_secret}
        ).encode()
        request = urllib.request.Request(
            self.token_url,
            data=body,
            headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
            payload = json.loads(response.read())
        self._token = payload["access_token"]
        self._token_expires_at = time.monotonic() + max(int(payload.get("expires_in", 1800)) - 30, 1)
        return self._token
