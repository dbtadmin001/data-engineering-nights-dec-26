SELECT 'duplicate_enriched_event_ids' AS check_name, count(*) AS failures
FROM (
    SELECT event_id FROM flight_lakehouse.aviation.flight_events_enriched
    WHERE event_time >= current_timestamp(6) - INTERVAL '30' DAY
    GROUP BY event_id HAVING count(*) > 1
)
UNION ALL
SELECT 'required_status_reconciliation', count(*)
FROM flight_lakehouse.aviation.flight_events_enriched
WHERE event_time >= current_timestamp(6) - INTERVAL '30' DAY
  AND weather_enrichment_required
  AND weather_enrichment_status NOT IN (
      'SUCCESS', 'TIMEOUT', 'RATE_LIMITED', 'INVALID_REQUEST',
      'PROVIDER_ERROR', 'NETWORK_ERROR', 'RETRY_EXHAUSTED', 'CIRCUIT_OPEN'
  )
UNION ALL
SELECT 'not_required_counted_as_failure', count(*)
FROM flight_lakehouse.aviation.flight_events_enriched
WHERE event_time >= current_timestamp(6) - INTERVAL '30' DAY
  AND weather_enrichment_status = 'NOT_REQUIRED'
  AND weather_enrichment_required
UNION ALL
SELECT 'null_weather_status', count(*)
FROM flight_lakehouse.aviation.flight_events_enriched
WHERE event_time >= current_timestamp(6) - INTERVAL '30' DAY
  AND weather_enrichment_status IS NULL
UNION ALL
SELECT 'invalid_airport_status', count(*)
FROM flight_lakehouse.aviation.flight_events_enriched
WHERE event_time >= current_timestamp(6) - INTERVAL '30' DAY
  AND airport_match_status NOT IN (
      'MATCHED', 'NO_CANDIDATE', 'BEYOND_MAX_DISTANCE',
      'REFERENCE_UNAVAILABLE', 'INVALID_LOCATION'
  )
UNION ALL
SELECT 'recent_view_outside_window', count(*)
FROM flight_lakehouse.aviation_analytics.recent_enriched_events
WHERE event_time < current_timestamp(6) - INTERVAL '24' HOUR
UNION ALL
SELECT 'non_deterministic_alert_class', count(*)
FROM flight_lakehouse.aviation_analytics.current_demo_alerts
WHERE alert_rule_version <> 'DEMO_ALERT_RULES_V1'
   OR alert_class NOT IN (
       'LOW_ALTITUDE_HIGH_WIND', 'LOW_ALTITUDE_FAR_FROM_AIRPORT',
       'WEATHER_ENRICHMENT_FAILURE', 'NO_AIRPORT_MATCH', 'STALE_OPERATIONAL_EVENT'
   );
