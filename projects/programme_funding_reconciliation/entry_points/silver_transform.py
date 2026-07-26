# Databricks notebook source
# MAGIC %md
# MAGIC # Programme Funding Reconciliation — Silver transform
# MAGIC
# MAGIC **Purpose:** Conform donors/programmes/exchange-rates/grants, build the
# MAGIC `silver_dim_programme` SCD2 table, and merge CSV + JSON contributions with
# MAGIC exact/conflicting-duplicate classification, cross-batch (Q3 JSON over CSV)
# MAGIC precedence, FX enrichment, and quarantine.
# MAGIC
# MAGIC **Inputs:** The 7 `bronze_*` tables `transform_silver` consumes (all except
# MAGIC `bronze_legacy_oracle_summary`, which feeds reconciliation directly).
# MAGIC
# MAGIC **Processing:** Thin wrapper around `modules/silver.py::transform_silver` and
# MAGIC `::merge_accepted_contributions` — no business logic here.
# MAGIC
# MAGIC **Expected outputs:** `silver_donors`, `silver_dim_programme`,
# MAGIC `silver_exchange_rates`, `silver_grants`, `silver_contributions_accepted`
# MAGIC (idempotent MERGE), `silver_contributions_quarantine`.

# COMMAND ----------

# ruff: noqa: F821
import os
import sys

try:
    notebook_path = (
        dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    )
    sys.path.append(os.path.normpath(f"/Workspace{os.path.dirname(notebook_path)}/.."))
except Exception:
    sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "src")))

from projects.programme_funding_reconciliation.modules.silver import (
    merge_accepted_contributions,
    transform_silver,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "medallion", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
if not catalog:
    raise ValueError("catalog widget is required")

bronze = {
    key: spark.table(f"{catalog}.{schema}.bronze_{key}")
    for key in (
        "donors",
        "programmes_q1",
        "programmes_q2",
        "exchange_rates",
        "grants",
        "contributions_csv",
        "contributions_json",
    )
}

# COMMAND ----------

silver, metrics = transform_silver(bronze)

silver["donors"].write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{schema}.silver_donors")
silver["dim_programme"].write.format("delta").mode("overwrite").saveAsTable(
    f"{catalog}.{schema}.silver_dim_programme"
)
silver["exchange_rates"].write.format("delta").mode("overwrite").saveAsTable(
    f"{catalog}.{schema}.silver_exchange_rates"
)
silver["grants"].write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.{schema}.silver_grants")
silver["contributions_quarantine"].write.format("delta").mode("overwrite").saveAsTable(
    f"{catalog}.{schema}.silver_contributions_quarantine"
)
merge_accepted_contributions(
    spark, silver["contributions_accepted"], f"{catalog}.{schema}.silver_contributions_accepted"
)

print(metrics)
