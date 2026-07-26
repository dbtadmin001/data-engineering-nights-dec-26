# Databricks notebook source
# MAGIC %md
# MAGIC # ADR Pharmacovigilance dashboard
# MAGIC
# MAGIC **Purpose:** Publish the decision view after the write-audit-publish Gold step
# MAGIC succeeds: case volume and seriousness, top suspect products/reactions,
# MAGIC facility reporting timeliness, and document-pipeline health/backlog.
# MAGIC
# MAGIC **Inputs:** `gold_adr_overview`, `gold_product_reaction`,
# MAGIC `gold_facility_reporting`, `gold_pipeline_health` (all case-grain via
# MAGIC `COUNT(DISTINCT case_reference)`, never `COUNT(*)`, per REQUIREMENTS.md).
# MAGIC
# MAGIC **Processing:** Reads the four governed Gold tables, aggregates in SQL, and
# MAGIC renders Plotly-backed analytical pages as HTML.
# MAGIC
# MAGIC **Expected outputs:** A Plotly HTML dashboard with case-volume KPIs, top
# MAGIC products/reactions, facility reporting quality, and document-pipeline health.

# COMMAND ----------

# ruff: noqa: F821
import html
import os
import sys

try:
    notebook_path = (
        dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    )
    sys.path.append(os.path.normpath(f"/Workspace{os.path.dirname(notebook_path)}/.."))
except Exception:
    sys.path.append(os.path.abspath(os.path.join(os.getcwd(), "src")))

import plotly.express as px
from IPython.display import HTML, clear_output, display as ipy_display
from pyspark.sql import functions as F

from projects.adr_pharmacovigilance.modules.dashboard import render_dashboard_html

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "medallion", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
if not catalog:
    raise ValueError("catalog widget is required")

overview = spark.table(f"{catalog}.{schema}.gold_adr_overview")
product_reaction = spark.table(f"{catalog}.{schema}.gold_product_reaction")
facility_reporting = spark.table(f"{catalog}.{schema}.gold_facility_reporting")
pipeline_health = spark.table(f"{catalog}.{schema}.gold_pipeline_health")
overview.createOrReplaceTempView("_dashboard_gold_adr_overview")
product_reaction.createOrReplaceTempView("_dashboard_gold_product_reaction")
facility_reporting.createOrReplaceTempView("_dashboard_gold_facility_reporting")

# COMMAND ----------

kpis = spark.sql(
    """
    SELECT
      SUM(distinct_case_count) AS total_cases,
      SUM(duplicate_case_count) AS duplicate_cases,
      SUM(CASE WHEN seriousness = 'Serious' THEN distinct_case_count ELSE 0 END) AS serious_cases,
      SUM(CASE WHEN report_type = 'FOLLOW-UP' THEN distinct_case_count ELSE 0 END) AS follow_up_cases
    FROM _dashboard_gold_adr_overview
    """
).collect()[0]

cases_by_outcome = spark.sql(
    """
    SELECT outcome, SUM(distinct_case_count) AS case_count
    FROM _dashboard_gold_adr_overview
    GROUP BY outcome
    ORDER BY case_count DESC
    """
).toPandas()

cases_by_pipeline = spark.sql(
    """
    SELECT source_pipeline, SUM(distinct_case_count) AS case_count
    FROM _dashboard_gold_adr_overview
    GROUP BY source_pipeline
    ORDER BY case_count DESC
    """
).toPandas()

top_products = spark.sql(
    """
    SELECT standard_product_name, SUM(distinct_case_count) AS case_count, SUM(serious_event_count) AS serious_event_count
    FROM _dashboard_gold_product_reaction
    GROUP BY standard_product_name
    ORDER BY case_count DESC
    LIMIT 10
    """
).toPandas()

top_reactions = spark.sql(
    """
    SELECT reaction_term, SUM(distinct_case_count) AS case_count
    FROM _dashboard_gold_product_reaction
    GROUP BY reaction_term
    ORDER BY case_count DESC
    LIMIT 10
    """
).toPandas()

cases_by_region = spark.sql(
    """
    SELECT region, SUM(distinct_case_count) AS case_count, ROUND(AVG(avg_days_to_report), 1) AS avg_days_to_report
    FROM _dashboard_gold_facility_reporting
    GROUP BY region
    ORDER BY case_count DESC
    """
).toPandas()

reporting_quality_by_facility_type = spark.sql(
    """
    SELECT
      facility_type,
      ROUND(AVG(avg_completeness_score), 2) AS avg_completeness_score,
      ROUND(AVG(avg_extraction_confidence), 2) AS avg_extraction_confidence
    FROM _dashboard_gold_facility_reporting
    GROUP BY facility_type
    ORDER BY avg_completeness_score DESC
    """
).toPandas()

pipeline_health_row = (
    pipeline_health.orderBy(F.desc("run_id")).limit(1).select(
        "documents_total", "cases_published", "review_queue_backlog", "dq_quarantine_count",
        "duplicate_document_count",
    ).collect()
)
pipeline_health_latest = pipeline_health_row[0] if pipeline_health_row else None

classification_breakdown = pipeline_health.groupBy("classification").agg(
    F.sum("classification_count").alias("document_count")
).orderBy(F.desc("document_count")).toPandas()

# COMMAND ----------


def annotate(figure, message):
    figure.add_annotation(
        text=message, x=0, y=1.12, xref="paper", yref="paper",
        showarrow=False, align="left", font={"size": 12, "color": "#52616f"},
    )


outcome_figure = px.pie(cases_by_outcome, values="case_count", names="outcome", title="Cases by outcome", hole=0.4)

pipeline_split_figure = px.bar(
    cases_by_pipeline, x="source_pipeline", y="case_count", title="Cases by source pipeline",
    labels={"source_pipeline": "Source pipeline", "case_count": "Distinct cases"},
)

top_products_figure = px.bar(
    top_products, x="case_count", y="standard_product_name", orientation="h",
    title="Top 10 suspect products by case count",
    labels={"case_count": "Distinct cases", "standard_product_name": "Product"},
)
annotate(top_products_figure, "Serious-event overlay available per product in the underlying table.")

top_reactions_figure = px.bar(
    top_reactions, x="case_count", y="reaction_term", orientation="h",
    title="Top 10 reported reactions by case count",
    labels={"case_count": "Distinct cases", "reaction_term": "Reaction"},
)

cases_by_region_figure = px.bar(
    cases_by_region, x="region", y="case_count", title="Cases by region",
    labels={"region": "Region", "case_count": "Distinct cases"},
)

reporting_quality_figure = px.bar(
    reporting_quality_by_facility_type, x="facility_type",
    y=["avg_completeness_score", "avg_extraction_confidence"], barmode="group",
    title="Reporting quality by facility type",
    labels={"facility_type": "Facility type", "value": "Average score"},
)

classification_figure = px.pie(
    classification_breakdown, values="document_count", names="classification",
    title="Document classification breakdown", hole=0.4,
)


def card(label, value):
    return (
        '<div class="dashboard-card"><div class="dashboard-label">'
        + html.escape(label) + '</div><div class="dashboard-value">'
        + html.escape(str(value)) + "</div></div>"
    )


summary_html = (
    '<div class="dashboard-grid">'
    + "".join((
        card("Total cases", f"{int(kpis.total_cases or 0):,}"),
        card("Serious cases", f"{int(kpis.serious_cases or 0):,}"),
        card("Follow-up cases", f"{int(kpis.follow_up_cases or 0):,}"),
        card("Duplicate cases", f"{int(kpis.duplicate_cases or 0):,}"),
    ))
    + "</div>"
)

trust_values = (
    ("Documents processed", f"{int(pipeline_health_latest.documents_total):,}" if pipeline_health_latest else "NOT_AVAILABLE"),
    ("Cases published", f"{int(pipeline_health_latest.cases_published):,}" if pipeline_health_latest else "NOT_AVAILABLE"),
    ("Review queue backlog", f"{int(pipeline_health_latest.review_queue_backlog):,}" if pipeline_health_latest else "NOT_AVAILABLE"),
    ("DQ quarantine count", f"{int(pipeline_health_latest.dq_quarantine_count):,}" if pipeline_health_latest else "NOT_AVAILABLE"),
    ("Duplicate documents", f"{int(pipeline_health_latest.duplicate_document_count):,}" if pipeline_health_latest else "NOT_AVAILABLE"),
)
trust_html = (
    '<section class="dashboard-trust"><div class="dashboard-label">Data trust</div>'
    '<div class="dashboard-trust-grid">'
    + "".join(
        '<div class="dashboard-trust-item"><div class="dashboard-label">'
        + html.escape(label) + '</div><div class="dashboard-trust-value">'
        + html.escape(str(value)) + "</div></div>"
        for label, value in trust_values
    )
    + "</div></section>"
)

dashboard_registry = [
    {
        "name": "Overview & trust",
        "visuals": [
            {"id": "cases-by-outcome", "figure": outcome_figure, "annotation": "Case outcome mix across both source pipelines."},
            {"id": "cases-by-pipeline", "figure": pipeline_split_figure, "annotation": "Historical event table vs. document pipeline contribution."},
        ],
    },
    {
        "name": "Products & reactions",
        "visuals": [
            {"id": "top-products", "figure": top_products_figure, "annotation": "Suspect products ranked by distinct case count."},
            {"id": "top-reactions", "figure": top_reactions_figure, "annotation": "Reported reactions ranked by distinct case count."},
        ],
    },
    {
        "name": "Facility reporting",
        "visuals": [
            {"id": "cases-by-region", "figure": cases_by_region_figure, "annotation": "Case volume by reporting region."},
            {"id": "reporting-quality", "figure": reporting_quality_figure, "annotation": "Average completeness and extraction-confidence scores by facility type."},
        ],
    },
    {
        "name": "Document pipeline health",
        "visuals": [
            {"id": "classification-breakdown", "figure": classification_figure, "annotation": "Document classification outcomes across the ingestion history."},
        ],
    },
]

dashboard_html = render_dashboard_html(
    title="ADR Pharmacovigilance Insights",
    subtitle=f"Governed Gold ADR overview - {catalog}.{schema}",
    summary_html=summary_html,
    trust_html=trust_html,
    pages=dashboard_registry,
)

# COMMAND ----------

clear_output(wait=True)
try:
    displayHTML(dashboard_html)
except NameError:
    ipy_display(HTML(dashboard_html))
