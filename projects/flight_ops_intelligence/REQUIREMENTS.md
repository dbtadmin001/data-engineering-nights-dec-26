# Requirements — Flight Ops Intelligence

New project (Phase 4). Same doc-first, sign-off-before-build process as
`chess_grandmaster`'s title tracker and `seismic_risk_monitor`.

## Data source (verified live, not assumed)

OpenSky Network REST API. Verified two things directly against the live
service while scoping this (2026-07-26), not from memory:

1. **Anonymous access works right now** — `GET /api/states/all` with a
   bounding box returned 84 real, live aircraft state vectors, format:
   `[icao24, callsign, origin_country, time_position, last_contact,
   longitude, latitude, baro_altitude, on_ground, velocity, true_track,
   vertical_rate, sensors, geo_altitude, squawk, spi, position_source]`.
2. **Authenticated access requires OAuth2 client-credentials** (confirmed
   against OpenSky's own current docs, not the old Basic Auth scheme this
   API used previously): token endpoint
   `https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token`,
   `client_id`/`client_secret` exchanged for a bearer token, **tokens expire
   after 30 minutes** (must refresh mid-run for any long-running poll loop).

## A real constraint that changes the scope decision

Anonymous and authenticated access are **not just a rate-limit
difference** — they unlock different capability:

| | Anonymous | Authenticated (OAuth2) |
|---|---|---|
| Data | Current state vectors only | Up to 1 hour historical (`time` param usable) |
| Resolution | 10-second | 5-second |
| Daily credits | 400 | 4,000–14,400 (tier-dependent) |
| `/flights/aircraft`, `/flights/arrival`, `/flights/departure`, `/tracks` | Not usable (need `time`/`begin`/`end` history) | Usable |

**I do not have OpenSky credentials.** I can build and unit-test an OAuth2
client-credentials implementation against the documented flow, but I
cannot verify it against the real token endpoint or real authenticated
responses the way `chess_grandmaster` and `seismic_risk_monitor` were
verified against their live (no-auth) APIs. Anonymous access I can verify
end-to-end right now, same bar as the other two projects — but it caps the
project to current-snapshot state vectors only; no flight history,
arrivals/departures, or tracks.

**Decision (2026-07-26): anonymous access only.** No OpenSky credentials
are available; building the OAuth2 path now would mean shipping unverified
auth code. Scope is current aircraft positions + derived Gold analytics
only. `/flights/aircraft`, `/flights/arrival`, `/flights/departure`,
`/tracks`, and any historical `time` parameter usage are deferred until
OAuth2 credentials exist and the authenticated flow can be verified for
real -- not attempted against mocks in the meantime.

## Functional requirements (apply to either path)

1. Poll `states/all`, optionally scoped to a bounding box (global query
   returns thousands of aircraft — a bounding box keeps this tractable for
   an MVP; a specific box is a config choice, not a code decision).
2. Ingest into Bronze with `_ingested_at`, `_run_id`, preserving the raw
   state vector array (position-indexed, not named — OpenSky's own format).
3. Silver: typed, one row per `(icao24, time_position)` observation —
   **not** upserted like seismic events; a `time_position` is itself a
   point-in-time position report, so history should accumulate, not
   overwrite. Deduplicate only exact-duplicate `(icao24, time_position)`
   pairs from overlapping polls.
4. Classify `on_ground` as a real boolean (already provided by the API,
   not derived), and flag anomalies OpenSky itself documents as possible:
   `null` position fields (radar coverage gaps), `spi` (special purpose
   indicator, e.g. transponder ident).
5. Gold products:
   - `gold_flight_activity_snapshot` — most recent position per aircraft
     currently in view.
   - `gold_country_activity` — aircraft counts by `origin_country`.
   - `gold_altitude_bands` — aircraft counts by altitude band (ground,
     low <10,000ft, cruise 10,000–35,000ft, high >35,000ft — standard
     aviation altitude bands, not invented).
6. Databricks Job/Bundle definition, matching `platforms/databricks/
   bundles/<project>/` (this project, not `src/core/`).

## Non-functional requirements

- Bearer token must never be logged or committed; reference by
  environment/secret name only (`OPENSKY_CLIENT_ID`/`OPENSKY_CLIENT_SECRET`
  if the OAuth2 path is chosen), matching the convention already used for
  Chess.com's `CHESS_USER_AGENT`.
- Token refresh must be handled inside the client (30-minute expiry) — not
  left to the caller to notice a 401 and restart.
- Reuse the bounded-retry/backoff HTTP client pattern already proven in
  `chess_grandmaster/modules/sources.py` and `seismic_risk_monitor/modules/
  sources.py`, not a third one-off implementation.

## Explicitly out of scope for the first build

- `/flights/aircraft`, `/flights/arrival`, `/flights/departure`, `/tracks`
  — all require authenticated historical access; deferred regardless of
  which path is chosen, added only once current-state monitoring is
  verified working.
- Multi-platform (Fabric/AWS) deployment, a dashboard notebook, and any
  automated polling schedule — same sequencing as the other two Phase 4
  projects so far.
