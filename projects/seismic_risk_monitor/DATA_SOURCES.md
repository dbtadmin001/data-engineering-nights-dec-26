# Verified Data Sources — Seismic Risk Monitor

## Source decision

**Default executable source:** USGS Earthquake Hazards Program GeoJSON summary feed.

No-key public API, U.S. federal government operated (usgs.gov), stable and
documented endpoint contract. Fetched and inspected directly against the
live endpoint while scoping this project (2026-07-26) — see the raw
response shape in `REQUIREMENTS.md`.

## Verified source registry

| Source | Status | Documentation or endpoint | Authentication | Intended use | Constraints and decision |
|---|---|---|---|---|---|
| USGS Earthquake GeoJSON summary feed | PRIMARY_EXECUTABLE | `https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson` (docs: `https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php`) | No authentication | Poll for current/recent seismic events; classify risk tier; regional/daily rollups | `Cache-Control: max-age=60` — polling more often than once per minute gains nothing. No documented rate limit published, but treat as a shared public government resource: bounded retry/backoff, descriptive User-Agent, no aggressive polling. |
| Deterministic local fixtures | MANDATORY_FALLBACK | `tests/fixtures/seismic_risk_monitor/` | None | Offline Bronze/Silver/Gold tests without live network access | Must include: a normal event, a revised event (same `id`, later `updated`, changed `mag`), a tsunami-flagged event, and a malformed/missing-field feature. |

## Environment and secret references

None. The feed requires no API key, token, or credential of any kind.

## Executable source acceptance criteria

1. The fixture profile runs without internet access.
2. A non-destructive source probe (single `all_day.geojson` fetch) succeeds
   and logs `metadata.count`/`metadata.generated` only — no raw event
   payload in logs.
3. Retries honor transient failures (timeouts, 5xx) with bounded
   exponential backoff, matching `chess_grandmaster/modules/sources.py`'s
   established pattern — reused, not reinvented.
4. Raw feed responses are retained in Bronze with source timestamp,
   ingestion timestamp, run ID, and feed variant used.
5. Silver upserts by `(id, updated)`, never blind-appends — a revised
   event must replace its prior Silver row, not duplicate it.
6. CI never calls the live feed by default; only fixture-based tests run
   in CI, matching this repo's existing CI-scope convention.
