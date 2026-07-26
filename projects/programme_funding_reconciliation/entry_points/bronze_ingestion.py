# Databricks notebook source
# MAGIC %md
# MAGIC # Programme Funding Reconciliation — Bronze ingestion
# MAGIC
# MAGIC **Purpose:** Copy the immutable assignment snapshot (8 static CSV/JSON/Parquet
# MAGIC sources) into the governed Unity Catalog landing volume, then ingest each into
# MAGIC a raw-fidelity `bronze_*` Delta table with `_ingest_ts`/`_source_file`/`_run_id`.
# MAGIC
# MAGIC **Inputs:** `bundle_raw_dir` (the Bundle-synced `data/raw/` directory).
# MAGIC
# MAGIC **Processing:** Thin wrapper around `modules/bronze.py::stage_raw_files` and
# MAGIC `::ingest_all_bronze` — no business logic here, per DATABRICKS_MAPPING.md.
# MAGIC
# MAGIC **Expected outputs:** `bronze_donors`, `bronze_programmes_q1`,
# MAGIC `bronze_programmes_q2`, `bronze_contributions_csv`, `bronze_contributions_json`,
# MAGIC `bronze_grants`, `bronze_exchange_rates`, `bronze_legacy_oracle_summary`.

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

from projects.programme_funding_reconciliation.modules.bronze import (
    ingest_all_bronze,
    stage_raw_files,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "medallion", "Schema")
dbutils.widgets.text("landing_volume", "raw_landing", "Landing volume")
dbutils.widgets.text("bundle_raw_dir", "", "Bundle-synced raw data directory")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
landing_volume = dbutils.widgets.get("landing_volume")
bundle_raw_dir = dbutils.widgets.get("bundle_raw_dir")
if not catalog or not bundle_raw_dir:
    raise ValueError("catalog and bundle_raw_dir widgets are required")

run_id = str(uuid.uuid4())

# COMMAND ----------

raw_data_dir = stage_raw_files(dbutils.fs, bundle_raw_dir, catalog, schema, landing_volume)
row_counts = ingest_all_bronze(spark, raw_data_dir, catalog, schema, run_id)
print({"run_id": run_id, "raw_data_dir": raw_data_dir, "row_counts": row_counts})
