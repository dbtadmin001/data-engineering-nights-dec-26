# Databricks notebook source
# MAGIC %md
# MAGIC # Purpose
# MAGIC Thin orchestration wrapper around `modules/jobs.py::run_bronze` — registers and
# MAGIC extracts arrived source documents, ingests historical ADR events and reference
# MAGIC tables into Bronze Delta tables.
# MAGIC
# MAGIC # Processing
# MAGIC All extraction/dedup/write logic lives in `modules/bronze.py`, orchestrated by
# MAGIC `modules/jobs.py::run_bronze`. This notebook only resolves widgets and calls it.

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

from projects.adr_pharmacovigilance.modules.jobs import run_bronze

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
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

# COMMAND ----------
result = run_bronze(spark, raw_dir, catalog, schema)
print(result)
