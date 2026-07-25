-- PURPOSE
-- Confirm that the published Gold ADR pharmacovigilance tables are queryable through
-- the approved SQL warehouse after the write-audit-publish (WAP) Gold step, and that
-- the Gold/Silver case-count reconciliation the WAP step gated on actually passed.
--
-- INPUTS
-- :catalog and :schema are named SQL-task parameters supplied by the Bundle. IDENTIFIER
-- resolves the dedicated environment-specific Unity Catalog tables without hardcoding them.
--
-- PROCESSING
-- Read-only serving validation. WAP already refused to publish if reconciliation failed
-- (modules/gold.py::write_gold_wap); this task re-derives the same check as an
-- independent, queryable confirmation.
--
-- EXPECTED OUTPUTS
-- Non-empty gold_adr_overview / gold_product_reaction / gold_facility_reporting /
-- gold_pipeline_health, and reconciliation_pass = true.

WITH silver_case_total AS (
  SELECT COUNT(DISTINCT case_reference) AS n
  FROM IDENTIFIER(:catalog || '.' || :schema || '.silver_cases')
),
gold_case_total AS (
  SELECT COUNT(DISTINCT case_reference) AS n
  FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_adr_overview_cases')
  WHERE source_pipeline = 'document_pipeline'
)
SELECT
  (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_adr_overview')) AS gold_adr_overview_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_product_reaction')) AS gold_product_reaction_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_facility_reporting')) AS gold_facility_reporting_rows,
  (SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :schema || '.gold_pipeline_health')) AS gold_pipeline_health_rows,
  (SELECT n FROM silver_case_total) AS silver_case_total,
  (SELECT n FROM gold_case_total) AS gold_case_total,
  (SELECT n FROM silver_case_total) = (SELECT n FROM gold_case_total) AS reconciliation_pass;
