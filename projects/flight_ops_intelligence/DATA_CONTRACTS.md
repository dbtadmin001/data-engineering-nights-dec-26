# Data Contracts — Flight Ops Intelligence

## Contract principles

- Bronze preserves the full raw state vector array (OpenSky's own
  position-indexed format).
- Silver permits only reviewed columns and explicit types.
- Gold schemas are stable analytical contracts.
- Every table defines business keys, event/observation time, ingestion
  time, and source lineage.

## MVP contracts

| Table | Grain / key | Core semantics | MVP update strategy |
|---|---|---|---|
| `bronze_flight_states` | One raw state vector per `(icao24, time_position, _run_id)` | Full raw 17-element state vector array plus `_ingested_at`, `_bounding_box`, `_run_id` | Append-only; Bronze is the immutable raw log |
| `silver_flight_states` | One row per `(icao24, time_position)` | Typed: `icao24`, `callsign`, `origin_country`, `time_position`, `last_contact`, `longitude`, `latitude`, `baro_altitude_m`, `on_ground`, `velocity_ms`, `true_track`, `vertical_rate_ms`, `geo_altitude_m`, `squawk`, `spi`, `altitude_band` | Deterministic dedup of exact `(icao24, time_position)` duplicates from overlapping polls; append (a position report is a point-in-time observation, not a mutable entity like a USGS event) |
| `gold_flight_activity_snapshot` | `icao24` | Most recent known position per aircraft currently in view | Full publish: latest `time_position` per `icao24` from Silver |
| `gold_country_activity` | `origin_country` | Aircraft counts by registered country of origin | Full publish from `gold_flight_activity_snapshot` |
| `gold_altitude_bands` | `altitude_band` | Aircraft counts by altitude band | Full publish from `gold_flight_activity_snapshot` |

## Altitude band classification (standard aviation bands, not invented)

| `altitude_band` | Condition |
|---|---|
| `ground` | `on_ground = true` |
| `low` | airborne, `baro_altitude_m` < 3048 (10,000 ft) |
| `cruise` | airborne, 3048 <= `baro_altitude_m` < 10668 (10,000–35,000 ft) |
| `high` | airborne, `baro_altitude_m` >= 10668 (35,000 ft) |
| `unknown` | airborne, `baro_altitude_m` is null (radar coverage gap — OpenSky documents this as expected, not an error) |

All MVP tables are non-PII public flight-tracking data (ADS-B broadcasts
are public by design) owned by this project.
