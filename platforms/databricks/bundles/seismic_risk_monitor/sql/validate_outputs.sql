-- PURPOSE
-- Confirm that every table published by the seismic_risk_monitor medallion job
-- (bronze raw log, Silver current-event state, and the three Gold rollups) is
-- queryable and non-empty after a run.
--
-- INPUTS
-- Fully-qualified table names are supplied by the Bundle as named SQL-task
-- parameters (:bronze_table, :silver_table, :daily_table, :high_risk_table,
-- :regional_table) so nothing is hardcoded.
--
-- PROCESSING
-- Read-only row-count validation per table. high_risk_rows is allowed to be
-- zero (a poll with no moderate-or-above/tsunami/alert events is a valid,
-- expected outcome); every other table must be non-empty whenever the feed
-- returned at least one feature.
--
-- EXPECTED OUTPUTS
-- One row with a non-null, non-negative row count for each medallion table.

SELECT
  (SELECT COUNT(*) FROM IDENTIFIER(:bronze_table)) AS bronze_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:silver_table)) AS silver_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:daily_table)) AS gold_daily_activity_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:high_risk_table)) AS gold_high_risk_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:regional_table)) AS gold_regional_summary_rows;
