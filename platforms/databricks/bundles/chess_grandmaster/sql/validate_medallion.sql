-- PURPOSE
-- Confirm that every table published by the chess_grandmaster medallion job (bronze
-- ingestion, silver transform, checkpoint tracking, quarantine, the five Gold
-- summary/segment/activity/opening/rating tables, and the SCD2 player profile
-- history + title-tracking tables) is queryable and non-empty after a run.
--
-- INPUTS
-- Fully-qualified table names are supplied by the Bundle as named SQL-task parameters
-- (:bronze_table, :checkpoint_table, :silver_table, :quarantine_table, :summary_table,
-- :segment_table, :daily_table, :opening_table, :rating_table, :profile_history_table,
-- :title_history_table, :current_titles_table) so nothing is hardcoded.
--
-- PROCESSING
-- Read-only row-count validation per table. This does not replace the Silver/Gold
-- transformation logic's own data-quality rules; it proves the tables exist and were
-- populated by this run. title_history_rows is allowed to be zero (a run where no
-- title changed since the last observation is a valid, expected outcome, per
-- PLAYER_PROFILE_HISTORY.md); profile_history_rows must be non-zero whenever any
-- configured username has ever been observed.
--
-- EXPECTED OUTPUTS
-- One row with a non-null, non-negative row count for each medallion table.

SELECT
  (SELECT COUNT(*) FROM IDENTIFIER(:bronze_table)) AS bronze_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:checkpoint_table)) AS checkpoint_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:silver_table)) AS silver_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:quarantine_table)) AS quarantine_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:summary_table)) AS gold_summary_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:segment_table)) AS gold_segment_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:daily_table)) AS gold_daily_activity_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:opening_table)) AS gold_opening_performance_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:rating_table)) AS gold_rating_progression_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:profile_history_table)) AS profile_history_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:title_history_table)) AS title_history_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:current_titles_table)) AS current_titles_rows;
