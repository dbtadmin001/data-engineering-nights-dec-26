# Verified Data Sources — Flight Ops Intelligence

## Source decision

**Default executable source:** OpenSky Network REST API, anonymous access.

No-key public access, verified live while scoping this project
(2026-07-26): `GET /api/states/all` with a bounding box returned 84 real,
current aircraft state vectors. OAuth2 client-credentials (authenticated,
historical) access is explicitly deferred — see `REQUIREMENTS.md`'s
decision — no credentials exist to build or verify it against today.

## Verified source registry

| Source | Status | Documentation or endpoint | Authentication | Intended use | Constraints and decision |
|---|---|---|---|---|---|
| OpenSky `states/all` | PRIMARY_EXECUTABLE | `https://opensky-network.org/api/states/all` (docs: `https://openskynetwork.github.io/opensky-api/rest.html`) | None (anonymous) | Current aircraft position/velocity/altitude snapshots | Anonymous: current state only (no `time` param), 10s resolution, ~400 credits/day by IP. A bounding box (`lamin`/`lomin`/`lamax`/`lomax`) keeps result size tractable and credit usage predictable — global queries return thousands of aircraft. |
| OpenSky OAuth2 endpoints (`/flights/*`, `/tracks`, historical `states/all`) | DEFERRED | `https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token` | OAuth2 client-credentials | Flight history, arrivals/departures, trajectories | Not implemented — no credentials available to build or verify against. Revisit when credentials exist. |
| Deterministic local fixtures | MANDATORY_FALLBACK | `tests/fixtures/flight_ops_intelligence/` | None | Offline Bronze/Silver/Gold tests without live network access | Must include: an airborne aircraft, a ground aircraft, an aircraft with null position fields (radar gap — OpenSky explicitly documents this as possible), and duplicate `(icao24, time_position)` observations from overlapping polls. |

## Environment and secret references

None for the anonymous path built here. If the OAuth2 path is built later:
`OPENSKY_CLIENT_ID` / `OPENSKY_CLIENT_SECRET`, referenced by name only,
never committed — same convention as `CHESS_USER_AGENT`.

## Executable source acceptance criteria

1. The fixture profile runs without internet access.
2. A non-destructive source probe (single bounding-box `states/all` fetch)
   succeeds and logs aggregate counts only (aircraft count, bbox used) —
   never raw state vectors in logs.
3. Retries honor transient failures (timeouts, 5xx, 429) with bounded
   exponential backoff, matching `chess_grandmaster`/`seismic_risk_monitor`'s
   established `sources.py` pattern — reused, not reinvented.
4. Raw feed responses are retained in Bronze with source timestamp,
   ingestion timestamp, run ID, and the bounding box used.
5. CI never calls the live API by default; only fixture-based tests run in
   CI, matching this repo's existing convention.
