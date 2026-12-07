"""Small verification-only Trino HTTP client; not the Iteration 9 query layer."""

from __future__ import annotations

import json
from dataclasses import dataclass
from urllib.request import Request, urlopen


@dataclass(frozen=True)
class QueryResult:
    columns: tuple[str, ...]
    rows: tuple[tuple[object, ...], ...]


class TrinoQueryError(RuntimeError):
    pass


def execute(server: str, user: str, sql: str, timeout_seconds: float = 30) -> QueryResult:
    request = Request(
        f"{server.rstrip('/')}/v1/statement",
        data=sql.encode(),
        headers={"X-Trino-User": user, "Content-Type": "text/plain; charset=utf-8"},
        method="POST",
    )
    payload = _read(request, timeout_seconds)
    columns: tuple[str, ...] = ()
    rows: list[tuple[object, ...]] = []
    while True:
        if payload.get("error"):
            error = payload["error"]
            raise TrinoQueryError(f"{error.get('errorName', 'TRINO_ERROR')}: {error.get('message', '')}")
        if payload.get("columns"):
            columns = tuple(column["name"] for column in payload["columns"])
        rows.extend(tuple(row) for row in payload.get("data", ()))
        next_uri = payload.get("nextUri")
        if not next_uri:
            return QueryResult(columns, tuple(rows))
        payload = _read(Request(next_uri, headers={"X-Trino-User": user}), timeout_seconds)


def _read(request: Request, timeout_seconds: float) -> dict:
    with urlopen(request, timeout=timeout_seconds) as response:
        return json.loads(response.read())
