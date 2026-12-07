# Regional source coverage

The operational map distinguishes **observed aircraft** from total flights.
OpenSky is a ground-receiver network, so an empty region means that this
pipeline received no position observations; it does not prove that the
airspace was empty.

## Dashboard sampling

`GET /api/v1/events/map` selects the latest position for each aircraft, assigns
it to a 10-degree spatial cell, and round-robins occupied cells before applying
the page limit. This prevents a large North American or European snapshot from
using the entire 500-marker budget.

`GET /api/v1/coverage/regions` reports the latest OpenSky-observed aircraft by
coarse geographic region. Its statuses are visibility indicators:

- `OBSERVED`: at least 25 aircraft observed;
- `SPARSE`: 5–24 aircraft observed;
- `LIMITED_OBSERVATIONS`: fewer than 5 aircraft observed.

These are not measures of actual traffic volume or receiver-service SLAs.

## Add a local ADS-B receiver

The preferred way to improve Ugandan and East African OpenSky visibility is to
operate a local 1090 MHz receiver:

1. Install an outdoor 1090 MHz antenna with unobstructed line of sight.
2. Connect an RTL-SDR/Radarcape-compatible receiver to an always-on Linux host.
3. Run a supported `dump1090`-compatible decoder.
4. Register the receiver using the OpenSky feeder instructions.
5. Use the OpenSky website username for feeder registration, not the REST API
   OAuth client ID.
6. Monitor receiver uptime and message rate independently of this pipeline.

No receiver password belongs in this repository. Store it in Ansible Vault and
template it only onto the receiver host.

## Secondary-provider boundary

A second provider must publish the existing canonical event contract to
`aviation.aircraft.raw`. Its adapter must:

- identify `source` with a stable provider name;
- preserve ICAO24 as `aircraft_id`;
- use the provider observation time as `event_time`;
- supply WGS84 latitude/longitude and documented units;
- avoid synthesizing missing positions;
- respect provider licensing, rate limits and retention terms.

Cross-provider reconciliation uses `(aircraft_id, event_time)` with a
configurable time tolerance. When two providers report the same aircraft,
retain source provenance and select the freshest valid position; do not count
the observations as two aircraft.

Provider activation remains intentionally disabled until a provider, licence
and credentials are approved.
