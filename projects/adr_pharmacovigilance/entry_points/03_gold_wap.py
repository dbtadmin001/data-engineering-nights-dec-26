# Databricks notebook source
# MAGIC %md
# MAGIC # Purpose
# MAGIC Thin orchestration wrapper around `modules/jobs.py::run_gold_wap` — builds each
# MAGIC Gold table into a `_staging` table and only publishes it if Gold/Silver case-count
# MAGIC reconciliation passes (write-audit-publish).
# MAGIC
# MAGIC # Processing
# MAGIC All build/reconcile/publish logic lives in `modules/gold.py`, orchestrated by
# MAGIC `modules/jobs.py::run_gold_wap`. This notebook only resolves widgets and calls it.

# COMMAND ----------
import os
import sys

try:
    notebook_path = (
        dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    )
    sys.path.append(os.path.normpath(f"/Workspace{os.path.dirname(notebook_path)}/.."))
except Exception:
    sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "src")))

from pyspark.sql import SparkSession

from projects.adr_pharmacovigilance.modules.jobs import run_gold_wap

# COMMAND ----------
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "medallion")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
if not catalog:
    raise ValueError("catalog widget is required")

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------
result = run_gold_wap(spark, catalog, schema)
print(result)
if not result.get("reconciliation_pass"):
    raise RuntimeError(f"Gold/Silver case-count reconciliation failed: {result}")
