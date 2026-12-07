SHOW SCHEMAS FROM flight_lakehouse;
SHOW TABLES FROM flight_lakehouse.aviation;
DESCRIBE flight_lakehouse.aviation.flight_events_enriched;
SELECT snapshot_id, committed_at, operation
FROM flight_lakehouse.aviation."flight_events_enriched$snapshots"
ORDER BY committed_at DESC
LIMIT 5;
SELECT file_path, record_count, file_size_in_bytes
FROM flight_lakehouse.aviation."flight_events_enriched$files"
LIMIT 10;

EXPLAIN (TYPE DISTRIBUTED)
SELECT event_id, event_time, weather_enrichment_status
FROM flight_lakehouse.aviation.flight_events_enriched
WHERE event_time >= TIMESTAMP '2026-07-01 00:00:00 UTC'
  AND event_time < TIMESTAMP '2026-08-01 00:00:00 UTC';
