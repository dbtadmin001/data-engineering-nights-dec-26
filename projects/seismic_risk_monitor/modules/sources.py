"""USGS Earthquake Hazards Program GeoJSON feed client.

No authentication (public government API). Bounded exponential backoff on
429 and transient 5xx/connection errors, honoring Retry-After when the
server sends one -- mirrors chess_grandmaster/modules/sources.py's proven
pattern rather than a new one-off implementation, per DATA_SOURCES.md.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass


@dataclass(frozen=True)
class FeedResource:
    feed_variant: str
    endpoint: str
    status: int
    payload: dict | None
    last_modified: str | None


class UsgsFeedClient:
    BASE_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary"

    def __init__(self, user_agent: str, timeout_seconds: float = 20, max_retries: int = 3):
        self._user_agent = user_agent
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries

    def get_feed(self, feed_variant: str = "all_day", *, last_modified: str | None = None) -> FeedResource:
        url = f"{self.BASE_URL}/{feed_variant}.geojson"
        headers = {"User-Agent": self._user_agent, "Accept": "application/json"}
        if last_modified:
            headers["If-Modified-Since"] = last_modified

        attempt = 0
        while True:
            request = urllib.request.Request(url, headers=headers)
            try:
                with urllib.request.urlopen(request, timeout=self._timeout_seconds) as response:
                    body = response.read()
                    return FeedResource(
                        feed_variant=feed_variant,
                        endpoint=url,
                        status=response.status,
                        payload=json.loads(body) if body else None,
                        last_modified=response.headers.get("Last-Modified"),
                    )
            except urllib.error.HTTPError as error:
                if error.code == 304:
                    return FeedResource(
                        feed_variant=feed_variant,
                        endpoint=url,
                        status=304,
                        payload=None,
                        last_modified=last_modified,
                    )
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
