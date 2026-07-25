# Databricks notebook source
# MAGIC %md
# MAGIC # Purpose
# MAGIC Thin orchestration wrapper around `modules/jobs.py::run_silver` — applies
# MAGIC reference-data mapping and data-quality quarantine rules to Bronze documents,
# MAGIC writing Silver case/version tables.
# MAGIC
# MAGIC # Processing
# MAGIC All mapping/quarantine/write logic lives in `modules/silver.py`, orchestrated by
# MAGIC `modules/jobs.py::run_silver`. This notebook only resolves widgets and calls it.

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

from projects.adr_pharmacovigilance.modules.jobs import run_silver

# COMMAND ----------
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "medallion")
dbutils.widgets.text("raw_dir", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
raw_dir = dbutils.widgets.get("raw_dir")
if not catalog or not raw_dir:
    raise ValueError("catalog and raw_dir widgets are required")

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------
result = run_silver(spark, raw_dir, catalog, schema)
print(result)
