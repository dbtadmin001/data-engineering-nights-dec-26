# Databricks notebook source
# MAGIC %md
# MAGIC # Programme Funding Reconciliation — Gold write-audit-publish
# MAGIC
# MAGIC **Purpose:** Build the Gold fact and programme/fiscal-year summary into
# MAGIC run-scoped staging tables, audit them (schema, grain, reconciliation to
# MAGIC accepted Silver), and only atomically replace the published Gold tables if
# MAGIC every check passes — per DATABRICKS_MAPPING.md's WAP requirement.
# MAGIC
# MAGIC **Inputs:** `silver_contributions_accepted`, `silver_donors`,
# MAGIC `silver_dim_programme`, `silver_grants`.
# MAGIC
# MAGIC **Processing:** Thin wrapper around `modules/gold.py::build_fact`,
# MAGIC `::build_programme_summary`, `::validate_additive_schema`, `::audit_gold`,
# MAGIC `::decide_publication`, `::publish_staged_table`. Publication is withheld
# MAGIC (current Gold left unchanged) if the audit finds a schema, grain,
# MAGIC reconciliation, or null-key problem -- that is `decide_publication`'s
# MAGIC documented contract, not an omission here.
# MAGIC
# MAGIC **Expected outputs:** `gold_fact_contributions`, `gold_programme_fy_summary`
# MAGIC (only on a passed audit), and one `gold_publication_audit` row per run either way.

# COMMAND ----------

# ruff: noqa: F821
import os
import sys
import uuid

try:
    notebook_path = (
        dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    )
    sys.path.append(os.path.normpath(f"/Workspace{os.path.dirname(notebook_path)}/.."))
except Exception:
    sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "src")))

from pyspark.sql import functions as F

from projects.programme_funding_reconciliation.modules.gold import (
    audit_gold,
    build_fact,
    build_programme_summary,
    decide_publication,
    publish_staged_table,
    validate_additive_schema,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "medallion", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
if not catalog:
    raise ValueError("catalog widget is required")

run_id = str(uuid.uuid4())
run_suffix = run_id.replace("-", "")

accepted = spark.table(f"{catalog}.{schema}.silver_contributions_accepted")
donors = spark.table(f"{catalog}.{schema}.silver_donors")
programmes = spark.table(f"{catalog}.{schema}.silver_dim_programme")
grants = spark.table(f"{catalog}.{schema}.silver_grants")

# COMMAND ----------

fact = build_fact(spark, accepted, donors, programmes, grants)
summary = build_programme_summary(spark, fact)

fact_target = f"{catalog}.{schema}.gold_fact_contributions"
summary_target = f"{catalog}.{schema}.gold_programme_fy_summary"
fact_staging = f"{fact_target}_wap_{run_suffix}"
summary_staging = f"{summary_target}_wap_{run_suffix}"
fact.write.format("delta").mode("overwrite").saveAsTable(fact_staging)
summary.write.format("delta").mode("overwrite").saveAsTable(summary_staging)

# COMMAND ----------

existing_schema = spark.table(fact_target).schema if spark.catalog.tableExists(fact_target) else None
schema_error = None
try:
    validate_additive_schema(fact.schema, existing_schema)
except ValueError as exc:
    schema_error = str(exc)

audit = audit_gold(fact, summary, accepted.count())
decision = decide_publication(audit, schema_error)

if decision.published:
    publish_staged_table(spark, fact_staging, fact_target, fact.columns)
    publish_staged_table(spark, summary_staging, summary_target, summary.columns)

spark.sql(f"DROP TABLE IF EXISTS {fact_staging}")
spark.sql(f"DROP TABLE IF EXISTS {summary_staging}")

# COMMAND ----------

audit_table = f"{catalog}.{schema}.gold_publication_audit"
(
    spark.createDataFrame(
        [(run_id, fact_target, decision.status, audit.fact_rows, decision.reason_code, decision.comment)],
        ["run_id", "target_table", "status", "row_count", "reason_code", "comment"],
    )
    .withColumn("audited_at", F.current_timestamp())
    .write.format("delta")
    .mode("append")
    .saveAsTable(audit_table)
)

print({"status": decision.status, "reason_code": decision.reason_code, "audit": audit})
