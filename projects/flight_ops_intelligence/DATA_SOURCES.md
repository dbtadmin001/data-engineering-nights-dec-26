# Verified Data Sources — Flight Ops Intelligence

## Source decision

**Default executable source:** OpenSky Network REST API with OAuth2
client-credentials.

Authenticated access is active in development. Credentials are loaded from
environment variables or a read-only JSON secret and are never committed to an
image or written to logs.

## Verified source registry

| Source | Status | Documentation or endpoint | Authentication | Intended use | Constraints and decision |
|---|---|---|---|---|---|
| OpenSky `states/all` | PRIMARY_EXECUTABLE | `https://opensky-network.org/api/states/all` (docs: `https://openskynetwork.github.io/opensky-api/rest.html`) | OAuth2 client credentials | Current aircraft position/velocity/altitude snapshots | Global calls return thousands of aircraft but visibility depends on OpenSky ground-receiver coverage. |
| Secondary ADS-B provider | APPROVAL_REQUIRED | Adapter contract in `operations/REGIONAL_COVERAGE.md` | Provider-specific secret | Fill verified regional visibility gaps | Disabled until provider licensing, credentials and retention terms are approved. |
| Deterministic local fixtures | MANDATORY_FALLBACK | `tests/fixtures/flight_ops_intelligence/` | None | Offline Bronze/Silver/Gold tests without live network access | Must include: an airborne aircraft, a ground aircraft, an aircraft with null position fields (radar gap — OpenSky explicitly documents this as possible), and duplicate `(icao24, time_position)` observations from overlapping polls. |

## Environment and secret references

`OPENSKY_CLIENT_ID` / `OPENSKY_CLIENT_SECRET` or
`OPENSKY_CREDENTIALS_FILE`, referenced by name only and never committed.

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
