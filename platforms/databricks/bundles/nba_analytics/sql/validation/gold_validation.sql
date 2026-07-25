-- PURPOSE
-- Confirm that the published Gold/KPI tables are queryable through the approved SQL
-- warehouse and expose the columns the dashboard depends on, after the Gold notebook
-- (03_gold.py) has run.
--
-- INPUTS
-- :catalog and :schema are named SQL-task parameters supplied by the Bundle. IDENTIFIER
-- resolves the dedicated environment-specific Unity Catalog tables without hardcoding them.
--
-- PROCESSING
-- Read-only serving validation against dim_player (SCD2), fct_player_game_stats, and the
-- two KPI tables built in 03_gold.py, plus the WAP publication audit trail for the run.
--
-- EXPECTED OUTPUTS
-- Non-empty result sets for each Gold/KPI table and the most recent publication audit
-- row for fct_player_game_stats with status = 'PUBLISHED'.

WITH dim_player_current AS (
  SELECT player_id, player_name, team_id, is_current
  FROM IDENTIFIER(:catalog || '.' || :schema || '.dim_player')
  WHERE is_current = true
),
fct_stats AS (
  SELECT player_id, game_id, points, rebounds, assists
  FROM IDENTIFIER(:catalog || '.' || :schema || '.fct_player_game_stats')
),
kpi_win AS (
  SELECT *
  FROM IDENTIFIER(:catalog || '.' || :schema || '.kpi_team_win_pct')
),
kpi_points AS (
  SELECT *
  FROM IDENTIFIER(:catalog || '.' || :schema || '.kpi_player_points_season')
),
latest_publication AS (
  SELECT target_table, status, row_count, reason_code, audited_at
  FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_publication_audit')
  WHERE target_table = 'fct_player_game_stats'
  QUALIFY ROW_NUMBER() OVER (ORDER BY audited_at DESC) = 1
)
SELECT
  (SELECT COUNT(*) FROM dim_player_current) AS dim_player_current_rows,
  (SELECT COUNT(*) FROM fct_stats) AS fct_player_game_stats_rows,
  (SELECT COUNT(*) FROM kpi_win) AS kpi_team_win_pct_rows,
  (SELECT COUNT(*) FROM kpi_points) AS kpi_player_points_season_rows,
  (SELECT status FROM latest_publication) AS latest_publication_status,
  (SELECT audited_at FROM latest_publication) AS latest_publication_audited_at;
