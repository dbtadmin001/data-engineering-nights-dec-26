# Data Contracts — Seismic Risk Monitor

## Contract principles

- Bronze preserves the full raw GeoJSON feature (unknown/future USGS
  fields survive).
- Silver permits only reviewed columns and explicit types.
- Gold schemas are stable analytical contracts.
- Every table defines business keys, event/observation time, ingestion
  time, and source lineage.

## MVP contracts

| Table | Grain / key | Core semantics | MVP update strategy |
|---|---|---|---|
| `bronze_seismic_events` | One raw feature per `(event_id, _run_id)` | Full raw GeoJSON feature plus `_ingested_at`, `_source_feed`, `_run_id` | Append-only; Bronze is the immutable raw log, revisions included |
| `silver_seismic_events` | One current row per `event_id` | Typed event: `event_id`, `magnitude`, `mag_type`, `place`, `event_time`, `updated_time`, `longitude`, `latitude`, `depth_km`, `significance`, `tsunami_flag`, `alert_level`, `status`, `risk_tier`, `felt_reports`, `network` | Delta MERGE keyed on `event_id`, replacing only when incoming `updated_time` is newer |
| `gold_seismic_activity_daily` | `event_date`, `risk_tier` | Event count, avg/max magnitude | Full publish from Silver |
| `gold_high_risk_events` | `event_id` | Moderate-or-above risk tier, or `tsunami_flag`/`alert_level` set | Full publish from Silver (standing watch list, not history) |
| `gold_regional_summary` | `region` (parsed from `place`) | Event count, max magnitude | Full publish from Silver |

## Risk tier classification (USGS magnitude bands, not invented)

| `risk_tier` | Magnitude range |
|---|---|
| `minor` | < 4.0 |
| `light` | 4.0 – 4.9 |
| `moderate` | 5.0 – 5.9 |
| `strong` | 6.0 – 6.9 |
| `major` | 7.0 – 7.9 |
| `great` | >= 8.0 |

All MVP tables are non-PII public seismic data owned by this project.
