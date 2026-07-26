"""OpenSky Network REST API client -- anonymous access only.

No authentication (see DATA_SOURCES.md: OAuth2 client-credentials access is
explicitly deferred, no credentials available). Bounded exponential backoff
on 429 and transient 5xx/connection errors, honoring Retry-After -- mirrors
chess_grandmaster/modules/sources.py and seismic_risk_monitor/modules/
sources.py's proven pattern rather than a new one-off implementation.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass


@dataclass(frozen=True)
class BoundingBox:
    lamin: float
    lomin: float
    lamax: float
    lomax: float


@dataclass(frozen=True)
class StatesResource:
    endpoint: str
    status: int
    time: int | None
    states: list[list] | None


class OpenSkyClient:
    BASE_URL = "https://opensky-network.org/api"

    def __init__(self, user_agent: str, timeout_seconds: float = 20, max_retries: int = 3):
        self._user_agent = user_agent
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries

    def get_states(self, bounding_box: BoundingBox | None = None) -> StatesResource:
        params = {}
        if bounding_box is not None:
            params = {
                "lamin": bounding_box.lamin,
                "lomin": bounding_box.lomin,
                "lamax": bounding_box.lamax,
                "lomax": bounding_box.lomax,
            }
        query = f"?{urllib.parse.urlencode(params)}" if params else ""
        url = f"{self.BASE_URL}/states/all{query}"
        headers = {"User-Agent": self._user_agent, "Accept": "application/json"}

        attempt = 0
        while True:
            request = urllib.request.Request(url, headers=headers)
            try:
                with urllib.request.urlopen(request, timeout=self._timeout_seconds) as response:
                    body = response.read()
                    payload = json.loads(body) if body else {}
                    return StatesResource(
                        endpoint=url,
                        status=response.status,
                        time=payload.get("time"),
                        states=payload.get("states"),
                    )
            except urllib.error.HTTPError as error:
                if (error.code == 429 or 500 <= error.code < 600) and attempt < self._max_retries:
                    time.sleep(self._backoff_seconds(attempt, error))
                    attempt += 1
                    continue
                raise
            except (urllib.error.URLError, TimeoutError):
                if attempt < self._max_retries:
                    time.sleep(self._backoff_seconds(attempt, None))
                    attempt += 1
                    continue
                raise

    @staticmethod
    def _backoff_seconds(attempt: int, error: urllib.error.HTTPError | None) -> float:
        if error is not None:
            retry_after = error.headers.get("Retry-After") if error.headers else None
            if retry_after and retry_after.isdigit():
                return float(retry_after)
        return min(2**attempt, 30)
