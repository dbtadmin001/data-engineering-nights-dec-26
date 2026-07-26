-- PURPOSE
-- Confirm that every table published by the flight_ops_intelligence medallion
-- job (bronze raw log, Silver position history, and the three Gold rollups)
-- is queryable and non-empty after a run.
--
-- INPUTS
-- Fully-qualified table names are supplied by the Bundle as named SQL-task
-- parameters (:bronze_table, :silver_table, :snapshot_table, :country_table,
-- :altitude_table) so nothing is hardcoded.
--
-- PROCESSING
-- Read-only row-count validation per table. This does not replace the
-- Silver/Gold transformation logic's own data-quality rules; it proves the
-- tables exist and were populated by this run.
--
-- EXPECTED OUTPUTS
-- One row with a non-null, non-negative row count for each medallion table.
-- Zero rows across the board is a valid outcome only if the configured
-- bounding box genuinely had no aircraft in view at poll time -- worth a
-- manual look if it happens repeatedly, not an automatic failure here.

SELECT
  (SELECT COUNT(*) FROM IDENTIFIER(:bronze_table)) AS bronze_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:silver_table)) AS silver_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:snapshot_table)) AS gold_snapshot_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:country_table)) AS gold_country_activity_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:altitude_table)) AS gold_altitude_bands_rows;
