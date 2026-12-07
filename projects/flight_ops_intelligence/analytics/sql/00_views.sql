CREATE SCHEMA IF NOT EXISTS flight_lakehouse.aviation_analytics;

CREATE OR REPLACE VIEW flight_lakehouse.aviation_analytics.recent_enriched_events
SECURITY DEFINER AS
SELECT
    event_id,
    aircraft_id,
    source,
    callsign,
    event_time,
    altitude_feet,
    latitude,
    longitude,
    nearest_airport_code,
    nearest_airport_name,
    nearest_airport_distance_km,
    wind_speed,
    wind_speed_unit,
    weather_enrichment_status,
    weather_enrichment_required,
    rule_id,
    rule_version,
    rule_reason,
    airport_match_status,
    date_diff('millisecond', ingested_at, persisted_at) AS pipeline_latency_ms,
    persisted_at,
    pipeline_version,
    schema_version
FROM flight_lakehouse.aviation.flight_events_enriched
WHERE event_time >= current_timestamp(6) - INTERVAL '24' HOUR;

CREATE OR REPLACE VIEW flight_lakehouse.aviation_analytics.current_operational_summary
SECURITY DEFINER AS
SELECT
    count(*) AS event_count,
    count_if(altitude_feet < rule_threshold_feet) AS low_altitude_event_count,
    count_if(weather_enrichment_required) AS enrichment_required_count,
    count_if(weather_enrichment_required AND weather_enrichment_status = 'SUCCESS') AS enrichment_success_count,
    count_if(
        weather_enrichment_required
        AND weather_enrichment_status NOT IN ('SUCCESS', 'NOT_REQUIRED')
    ) AS enrichment_failure_count,
    100.0 * count_if(weather_enrichment_required AND weather_enrichment_status = 'SUCCESS')
        / NULLIF(count_if(weather_enrichment_required), 0) AS enrichment_success_percentage,
    count_if(airport_match_status = 'MATCHED') AS airport_match_count,
    100.0 * count_if(airport_match_status = 'MATCHED')
        / NULLIF(count(*), 0) AS airport_match_percentage,
    avg(date_diff('millisecond', ingested_at, persisted_at)) AS average_pipeline_latency_ms,
    approx_percentile(
        CAST(date_diff('millisecond', ingested_at, persisted_at) AS DOUBLE), 0.95
    ) AS p95_pipeline_latency_ms,
    max(event_time) AS data_through
FROM flight_lakehouse.aviation.flight_events_enriched
WHERE event_time >= current_timestamp(6) - INTERVAL '24' HOUR;

CREATE OR REPLACE VIEW flight_lakehouse.aviation_analytics.current_demo_alerts
SECURITY DEFINER AS
SELECT
    event_id,
    aircraft_id,
    callsign,
    event_time,
    altitude_feet,
    nearest_airport_code,
    nearest_airport_distance_km,
    wind_speed,
    weather_enrichment_status,
    rule_reason,
    alert_class,
    alert_reason,
    'DEMO_ALERT_RULES_V1' AS alert_rule_version
FROM (
    SELECT e.*, 'LOW_ALTITUDE_HIGH_WIND' AS alert_class,
        'altitude below 5000 ft and wind speed at least 15 m/s' AS alert_reason
    FROM flight_lakehouse.aviation.flight_events_enriched e
    WHERE event_time >= current_timestamp(6) - INTERVAL '2' HOUR
      AND altitude_feet < 5000 AND wind_speed >= 15 AND wind_speed_unit = 'm/s'
    UNION ALL
    SELECT e.*, 'LOW_ALTITUDE_FAR_FROM_AIRPORT',
        'altitude below 5000 ft and matched airport is more than 100 km away'
    FROM flight_lakehouse.aviation.flight_events_enriched e
    WHERE event_time >= current_timestamp(6) - INTERVAL '2' HOUR
      AND altitude_feet < 5000 AND nearest_airport_distance_km > 100
    UNION ALL
    SELECT e.*, 'WEATHER_ENRICHMENT_FAILURE',
        'required weather enrichment did not succeed'
    FROM flight_lakehouse.aviation.flight_events_enriched e
    WHERE event_time >= current_timestamp(6) - INTERVAL '2' HOUR
      AND weather_enrichment_required
      AND weather_enrichment_status NOT IN ('SUCCESS', 'NOT_REQUIRED')
    UNION ALL
    SELECT e.*, 'NO_AIRPORT_MATCH', 'airport matching did not produce a match'
    FROM flight_lakehouse.aviation.flight_events_enriched e
    WHERE event_time >= current_timestamp(6) - INTERVAL '2' HOUR
      AND airport_match_status IN ('NO_CANDIDATE', 'BEYOND_MAX_DISTANCE', 'REFERENCE_UNAVAILABLE')
    UNION ALL
    SELECT e.*, 'STALE_OPERATIONAL_EVENT', 'event is more than 10 minutes behind current time'
    FROM flight_lakehouse.aviation.flight_events_enriched e
    WHERE event_time >= current_timestamp(6) - INTERVAL '24' HOUR
      AND event_time < current_timestamp(6) - INTERVAL '10' MINUTE
) alerts;

CREATE OR REPLACE VIEW flight_lakehouse.aviation_analytics.enrichment_performance
SECURITY DEFINER AS
SELECT
    date_trunc('hour', event_time) AS event_hour,
    count_if(weather_enrichment_required) AS enrichment_required_events,
    sum(CASE WHEN weather_enrichment_required THEN weather_attempt_count ELSE 0 END) AS request_attempts,
    count_if(weather_enrichment_status = 'SUCCESS') AS successful_enrichments,
    count_if(weather_enrichment_required AND weather_enrichment_status NOT IN ('SUCCESS', 'NOT_REQUIRED'))
        AS failed_enrichments,
    count_if(weather_failure_code = 'TIMEOUT') AS timeout_failures,
    count_if(weather_enrichment_status = 'SUCCESS' AND weather_attempt_count > 1) AS retry_recoveries,
    count_if(weather_cache_hit) AS cache_hits,
    100.0 * count_if(weather_cache_hit) / NULLIF(count_if(weather_enrichment_required), 0)
        AS cache_hit_percentage,
    avg(weather_latency_ms) FILTER (WHERE weather_enrichment_status = 'SUCCESS') AS average_latency_ms,
    approx_percentile(weather_latency_ms, 0.95)
        FILTER (WHERE weather_enrichment_status = 'SUCCESS') AS p95_latency_ms
FROM flight_lakehouse.aviation.flight_events_enriched
WHERE event_time >= current_timestamp(6) - INTERVAL '30' DAY
GROUP BY 1;

CREATE OR REPLACE VIEW flight_lakehouse.aviation_analytics.pipeline_data_quality
SECURITY DEFINER AS
SELECT
    current_timestamp(6) AS generated_at,
    (SELECT count(*) FROM flight_lakehouse.aviation.flight_events_enriched
        WHERE event_time >= current_timestamp(6) - INTERVAL '24' HOUR) AS valid_enriched_records,
    (SELECT count(*) FROM flight_lakehouse.aviation.flight_events_quarantine
        WHERE quarantined_at >= current_timestamp(6) - INTERVAL '24' HOUR) AS invalid_records,
    CAST(NULL AS BIGINT) AS late_records_unavailable,
    CAST(NULL AS BIGINT) AS duplicate_records_unavailable,
    (SELECT count(*) FROM flight_lakehouse.aviation.flight_enrichment_failures
        WHERE final_failure_time >= current_timestamp(6) - INTERVAL '24' HOUR) AS enrichment_failures,
    (SELECT count(*) FROM flight_lakehouse.aviation.flight_events_enriched
        WHERE event_time >= current_timestamp(6) - INTERVAL '24' HOUR
          AND airport_match_status <> 'MATCHED') AS no_airport_matches;

CREATE OR REPLACE VIEW flight_lakehouse.aviation_analytics.historical_airport_analysis
SECURITY DEFINER AS
SELECT
    CAST(event_time AS DATE) AS event_date,
    hour(event_time) AS event_hour_utc,
    nearest_airport_code,
    nearest_airport_name,
    count(*) AS event_count,
    count_if(altitude_feet < 5000) AS low_altitude_events,
    avg(wind_speed) FILTER (WHERE wind_speed_unit = 'm/s') AS average_wind_speed_mps,
    100.0 * count_if(weather_enrichment_status = 'SUCCESS')
        / NULLIF(count_if(weather_enrichment_required), 0) AS enrichment_success_percentage,
    avg(nearest_airport_distance_km) AS average_distance_km,
    approx_percentile(nearest_airport_distance_km, 0.95) AS p95_distance_km
FROM flight_lakehouse.aviation.flight_events_enriched
WHERE event_time >= current_timestamp(6) - INTERVAL '90' DAY
GROUP BY 1, 2, 3, 4;

CREATE OR REPLACE VIEW flight_lakehouse.aviation_analytics.event_evidence
SECURITY DEFINER AS
SELECT event_id, 'ENRICHED' AS evidence_type, event_time AS evidence_time,
    aircraft_id, weather_enrichment_status AS status,
    CAST(NULL AS VARCHAR) AS error_code, CAST(NULL AS VARCHAR) AS error_message,
    ingested_at, flink_processed_at, persisted_at, rule_id, rule_version,
    rule_reason, weather_request_time, weather_response_time,
    airport_match_timestamp, airport_match_status, pipeline_version,
    schema_version, source_metadata_json
FROM flight_lakehouse.aviation.flight_events_enriched
UNION ALL
SELECT event_id, 'QUARANTINE', COALESCE(event_time, quarantined_at),
    aircraft_id, error_category, error_code, error_message,
    CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE),
    CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE), quarantined_at,
    CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR), error_stage,
    CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE),
    CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE),
    CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE), CAST(NULL AS VARCHAR),
    pipeline_version, CAST(NULL AS INTEGER), CAST(NULL AS VARCHAR)
FROM flight_lakehouse.aviation.flight_events_quarantine
UNION ALL
SELECT event_id, 'WEATHER_FAILURE', COALESCE(event_time, final_failure_time),
    aircraft_id, status, failure_code, failure_message,
    CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE),
    CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE), final_failure_time,
    CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR), CAST(NULL AS VARCHAR),
    first_request_time, final_failure_time,
    CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE), CAST(NULL AS VARCHAR),
    pipeline_version, CAST(NULL AS INTEGER), CAST(NULL AS VARCHAR)
FROM flight_lakehouse.aviation.flight_enrichment_failures;
