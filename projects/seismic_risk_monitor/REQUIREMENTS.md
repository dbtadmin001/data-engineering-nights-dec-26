# Requirements — Seismic Risk Monitor

New project (Phase 4). Follows the same doc-first, sign-off-before-build
process used for `chess_grandmaster`'s title tracker: this file plus
`DATA_SOURCES.md` and `DATA_CONTRACTS.md` are the scope to review before any
code is written.

## Data source (verified live, not assumed)

USGS Earthquake Hazards Program public GeoJSON feed:
`https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{threshold}_{period}.geojson`

- No authentication.
- `threshold` in `{significant, 4.5, 2.5, 1.0, all}`, `period` in
  `{hour, day, week, month}` — 20 fixed feed variants, U.S. government
  operated, well documented at
  `https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php`.
- Verified response shape directly (not from memory): `FeatureCollection`
  with `metadata.count`/`generated` and one `Feature` per event, each with
  `id` (stable, e.g. `us7000t3hq`) and properties `mag`, `magType`, `place`,
  `time`, `updated`, `status`, `tsunami`, `alert`, `sig` (significance
  score), `felt`, `cdi`, `mmi`, `nst`, `gap`, `dmin`, `rms`, `net`, `type`,
  plus `geometry.coordinates` = `[longitude, latitude, depth_km]`.
- No `ETag`; `Last-Modified` and `Cache-Control: max-age=60` are present —
  the feed refreshes roughly every minute. Conditional GET (`If-Modified-
  Since`) is usable but secondary: the feed is a rolling window of *all*
  current events, not one stable resource per request, so per-event
  deduplication by `(id, updated)` matters more than feed-level caching.
- Events are **mutable**: USGS revises magnitude/location as more seismic
  station data arrives, bumping `updated` on the same `id`. Silver must
  upsert-by-latest-`updated`, not append-only.

## Functional requirements

1. Poll `all_day.geojson` on a schedule (the broadest, most current window —
   covers every event `significant` through `all`, so no separate polling
   needed per threshold).
2. Ingest into Bronze with `_ingested_at`, `_source_feed`, `_run_id`,
   preserving the full raw feature JSON (unknown/future USGS fields survive).
3. Transform to a typed Silver contract: one current row per event `id`,
   upserted by latest `updated` timestamp (Delta MERGE, not overwrite —
   events outside today's window must not be lost).
4. Classify each event into a risk tier using USGS's own published
   magnitude bands (not invented): minor (<4.0), light (4.0–4.9), moderate
   (5.0–5.9), strong (6.0–6.9), major (7.0–7.9), great (8.0+).
5. Produce Gold products:
   - `gold_seismic_activity_daily` — event counts, avg/max magnitude, by
     event date and risk tier.
   - `gold_high_risk_events` — events at moderate-or-above risk tier, or
     with `tsunami = 1` / `alert` set, surfaced as a standing watch list.
   - `gold_regional_summary` — event counts and max magnitude grouped by a
     coarse region derived from `place` (USGS's own free-text location,
     e.g. "126 km E of Chalkyitsik, Alaska" — parse the trailing
     region/country segment; do not invent a geocoding service for this).
6. Idempotent re-runs: reprocessing the same feed poll must not duplicate
   Silver/Gold rows.
7. Databricks Job/Bundle definition, matching the established
   `platforms/databricks/bundles/<project>/` pattern (this project, not
   `src/core/` — `ADDING_PROJECTS.md`'s shared-`src/core/` pattern is stale;
   every real migrated project keeps business logic in `projects/<name>/
   modules/`, confirmed by reading them, not by trusting that doc).

## Non-functional requirements

- No secrets required (public, unauthenticated API) — nothing to store.
- Bronze preserves raw payload; Silver/Gold avoid `SELECT *`.
- Source/API failure must produce actionable diagnostics (this is a
  government feed with no SLA guarantee — timeouts and 5xx are expected
  occasionally, not exceptional).
- Reuse the bounded-retry/backoff HTTP client pattern already proven in
  `chess_grandmaster/modules/sources.py`, not a new one-off implementation.

## Explicitly out of scope for the first build

- Multi-platform (Fabric/AWS) deployment — Databricks first, matching how
  every other project here was actually built, docs claiming otherwise
  notwithstanding.
- A dashboard notebook — added once the medallion pipeline itself is
  verified against real data, same sequencing as the chess title tracker.
- Historical backfill beyond what `all_day`/`all_week` naturally provides.
  USGS offers a separate query API for arbitrary historical ranges; not
  needed for a "monitor" (current/ongoing risk), and adding it would be new
  scope, not this project's MVP.
