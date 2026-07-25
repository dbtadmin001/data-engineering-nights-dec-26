# Databricks notebook source
# MAGIC %md
# MAGIC # Purpose
# MAGIC Thin orchestration wrapper around the resumable stage-execution pipeline in
# MAGIC `modules/jobs.py`. Invoked once per medallion stage (bronze, silver, gold) by the
# MAGIC job, with `from_stage`/`to_stage` narrowing which stage(s) run on that invocation.
# MAGIC
# MAGIC # Processing
# MAGIC Reads job/task widgets, converts them to `run_pipeline()`'s expected types, and
# MAGIC delegates entirely to that function. All resumability, fingerprinting, and stage-
# MAGIC ledger logic lives in `modules/execution.py` and `modules/jobs.py` — this notebook
# MAGIC adds no business logic of its own.
# MAGIC
# MAGIC # Expected outputs
# MAGIC Whatever `run_pipeline()` publishes for the requested stage range, plus a JSON
# MAGIC summary line (pipeline_run_id, planned/skipped/completed stages) printed to stdout.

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

from projects.hr_data_project.modules.jobs import run_pipeline

# COMMAND ----------
dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "medallion")
dbutils.widgets.text("landing_volume", "raw_landing")
dbutils.widgets.text("source_base_path", "")
dbutils.widgets.text("from_stage", "bronze")
dbutils.widgets.text("to_stage", "gold")
dbutils.widgets.text("force_stage", "")
dbutils.widgets.text("resume", "true")
dbutils.widgets.text("source_fingerprint", "")
dbutils.widgets.text("configuration_hash", "")
dbutils.widgets.text("code_sha", "")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source_base_path = dbutils.widgets.get("source_base_path") or None
from_stage = dbutils.widgets.get("from_stage")
to_stage = dbutils.widgets.get("to_stage")
force_stage_raw = dbutils.widgets.get("force_stage")
force_stages = tuple(s.strip() for s in force_stage_raw.split(",") if s.strip())
resume = dbutils.widgets.get("resume").strip().lower() == "true"
source_fingerprint = dbutils.widgets.get("source_fingerprint") or None
configuration_hash = dbutils.widgets.get("configuration_hash") or None
code_sha = dbutils.widgets.get("code_sha") or None

if not catalog:
    raise ValueError("catalog widget is required")

# COMMAND ----------
run_pipeline(
    catalog,
    schema,
    source_base_path=source_base_path,
    from_stage=from_stage,
    to_stage=to_stage,
    force_stages=force_stages,
    resume=resume,
    source_fingerprint=source_fingerprint,
    configuration_hash=configuration_hash,
    code_sha=code_sha,
)
