"""Chess.com Published Data API (PubAPI) client.

No authentication (per DATA_SOURCES.md: "No authentication" / "cleanest
no-key public API project"). Supports conditional GET (ETag / Last-Modified)
and bounded exponential backoff on 429 and transient 5xx/connection errors,
per DATA_SOURCES.md's executable-source acceptance criteria.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass


@dataclass(frozen=True)
class ApiResource:
    kind: str
    endpoint: str
    status: int
    payload: dict | None
    etag: str | None
    last_modified: str | None


class ChessComClient:
    BASE_URL = "https://api.chess.com/pub"

    def __init__(self, user_agent: str, timeout_seconds: float = 20, max_retries: int = 3):
        self._user_agent = user_agent
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries

    def get(
        self,
        kind: str,
        url: str,
        *,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> ApiResource:
        headers = {"User-Agent": self._user_agent, "Accept": "application/json"}
        if etag:
            headers["If-None-Match"] = etag
        if last_modified:
            headers["If-Modified-Since"] = last_modified

        attempt = 0
        while True:
            request = urllib.request.Request(url, headers=headers)
            try:
                with urllib.request.urlopen(request, timeout=self._timeout_seconds) as response:
                    body = response.read()
                    return ApiResource(
                        kind=kind,
                        endpoint=url,
                        status=response.status,
                        payload=json.loads(body) if body else None,
                        etag=response.headers.get("ETag"),
                        last_modified=response.headers.get("Last-Modified"),
                    )
            except urllib.error.HTTPError as error:
                if error.code == 304:
                    return ApiResource(
                        kind=kind,
                        endpoint=url,
                        status=304,
                        payload=None,
                        etag=etag,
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

    def iter_user_games(
        self,
        *,
        usernames: list[str],
        archive_months: int,
        conditionals: dict[str, dict[str, str]],
        known_archives: dict[str, list[str]],
    ) -> Iterator[ApiResource]:
        """Yield an archive-index resource per user, then one games resource per
        of their most recent `archive_months` monthly archives."""
        for username in usernames:
            archives_url = f"{self.BASE_URL}/player/{username}/games/archives"
            cond = conditionals.get(archives_url, {})
            archive_resource = self.get(
                "archive_index",
                archives_url,
                etag=cond.get("etag"),
                last_modified=cond.get("last_modified"),
            )
            yield archive_resource

            if archive_resource.status == 304:
                archive_urls = known_archives.get(username, [])
            else:
                archive_urls = (archive_resource.payload or {}).get("archives", [])

            for archive_url in archive_urls[-archive_months:]:
                cond = conditionals.get(archive_url, {})
                yield self.get(
                    "games",
                    archive_url,
                    etag=cond.get("etag"),
                    last_modified=cond.get("last_modified"),
                )
