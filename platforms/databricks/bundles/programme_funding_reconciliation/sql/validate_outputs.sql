-- PURPOSE
-- Confirm that the published Gold fact and programme/fiscal-year summary
-- tables are queryable, and that the fact grain reconciles to the accepted
-- Silver contributions row count (mirroring the same check gold_wap.py's
-- WAP audit already gated publication on -- an independent, queryable
-- confirmation, not a substitute for it).
--
-- INPUTS
-- :catalog and :schema are named SQL-task parameters supplied by the Bundle.
--
-- EXPECTED OUTPUTS
-- Non-empty gold_fact_contributions / gold_programme_fy_summary, and
-- fact_rows == accepted_rows with the latest publication status = 'PUBLISHED'.

WITH latest_publication AS (
  SELECT status, row_count, reason_code, audited_at
  FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_publication_audit')
  QUALIFY ROW_NUMBER() OVER (ORDER BY audited_at DESC) = 1
)
SELECT
  (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_fact_contributions')) AS fact_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_programme_fy_summary')) AS summary_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.silver_contributions_accepted')) AS accepted_rows,
  (SELECT status FROM latest_publication) AS latest_publication_status,
  (SELECT reason_code FROM latest_publication) AS latest_publication_reason_code,
  (SELECT audited_at FROM latest_publication) AS latest_publication_audited_at;
