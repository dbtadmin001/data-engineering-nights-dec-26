-- PURPOSE
-- Confirm that the Gold workforce-gap table and its publication audit trail are
-- queryable through the approved SQL warehouse after the orchestrated pipeline run.
--
-- INPUTS
-- :catalog and :schema are named SQL-task parameters supplied by the Bundle. IDENTIFIER
-- resolves the dedicated environment-specific Unity Catalog tables without hardcoding them.
--
-- PROCESSING
-- Read-only serving validation. Row, key, and quality checks already ran against
-- Bronze/Silver/Gold via the schema and quality contracts inside run_bronze/run_silver/
-- run_gold before this task was allowed to execute.
--
-- EXPECTED OUTPUTS
-- Non-empty gold_workforce_gap and hr_data_project_gold_metrics, and the most recent
-- publication audit row with status = 'PUBLISHED'.

WITH latest_publication AS (
  SELECT status, row_count, reason_code, audited_at
  FROM IDENTIFIER(:catalog || '.' || :schema || '.hr_data_project_gold_publication_audit')
  QUALIFY ROW_NUMBER() OVER (ORDER BY audited_at DESC) = 1
)
SELECT
  (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_workforce_gap')) AS gold_workforce_gap_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.hr_data_project_gold_metrics')) AS gold_metrics_rows,
  (SELECT status FROM latest_publication) AS latest_publication_status,
  (SELECT row_count FROM latest_publication) AS latest_publication_row_count,
  (SELECT audited_at FROM latest_publication) AS latest_publication_audited_at;
