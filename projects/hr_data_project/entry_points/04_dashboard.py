# Databricks notebook source
# MAGIC %md
# MAGIC # HR Workforce Gap dashboard
# MAGIC
# MAGIC **Purpose:** Publish the decision view after the resumable Gold stage
# MAGIC succeeds: skill-gap severity by office/skill, demand-vs-supply, recommended
# MAGIC actions, and a publication-audit trust panel.
# MAGIC
# MAGIC **Inputs:** `gold_workforce_gap` (grain: office_id x skill_id) and
# MAGIC `hr_data_project_gold_publication_audit`.
# MAGIC
# MAGIC **Processing:** Reads the governed Gold table, aggregates in SQL, and renders
# MAGIC Plotly-backed analytical pages as HTML via `modules/dashboard.py::render_dashboard_html`.
# MAGIC
# MAGIC **Expected outputs:** A Plotly HTML dashboard with Gold KPIs, gap severity and
# MAGIC recommended-action breakdowns, top skill gaps, and the latest publication
# MAGIC status/row count/timestamp.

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

from projects.hr_data_project.modules.dashboard import render_dashboard_html

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "medallion", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
if not catalog:
    raise ValueError("catalog widget is required")

gold_table = f"{catalog}.{schema}.gold_workforce_gap"
audit_table = f"{catalog}.{schema}.hr_data_project_gold_publication_audit"

gold = spark.table(gold_table)
gold.createOrReplaceTempView("_dashboard_gold_workforce_gap")
audit = spark.table(audit_table)

# COMMAND ----------

kpis = spark.sql(
    """
    SELECT
      COUNT(*) AS gap_rows,
      COUNT(DISTINCT office_id) AS offices,
      COUNT(DISTINCT skill_id) AS skills,
      SUM(CASE WHEN gap_severity = 'Critical' THEN 1 ELSE 0 END) AS critical_gaps,
      ROUND(AVG(gap_value), 2) AS avg_gap_value
    FROM _dashboard_gold_workforce_gap
    """
).collect()[0]

gap_by_office = spark.sql(
    """
    SELECT office_id, region, ROUND(SUM(gap_value), 2) AS total_gap_value
    FROM _dashboard_gold_workforce_gap
    GROUP BY office_id, region
    ORDER BY total_gap_value DESC
    LIMIT 15
    """
).toPandas()

severity_breakdown = spark.sql(
    """
    SELECT gap_severity, COUNT(*) AS gap_rows
    FROM _dashboard_gold_workforce_gap
    GROUP BY gap_severity
    ORDER BY gap_rows DESC
    """
).toPandas()

top_skill_gaps = spark.sql(
    """
    SELECT skill_name, ROUND(SUM(gap_value), 2) AS total_gap_value
    FROM _dashboard_gold_workforce_gap
    GROUP BY skill_name
    ORDER BY total_gap_value DESC
    LIMIT 10
    """
).toPandas()

recommended_actions = spark.sql(
    """
    SELECT recommended_action, COUNT(*) AS gap_rows
    FROM _dashboard_gold_workforce_gap
    GROUP BY recommended_action
    ORDER BY gap_rows DESC
    """
).toPandas()

latest_audit_rows = audit.orderBy(F.desc("audited_at")).limit(1).collect()
latest_audit = latest_audit_rows[0] if latest_audit_rows else None

# COMMAND ----------


def annotate(figure, message):
    figure.add_annotation(
        text=message, x=0, y=1.12, xref="paper", yref="paper",
        showarrow=False, align="left", font={"size": 12, "color": "#52616f"},
    )


gap_by_office_figure = px.bar(
    gap_by_office, x="office_id", y="total_gap_value", color="region",
    title="Skill gap by office", labels={"office_id": "Office", "total_gap_value": "Total gap value"},
)
annotate(gap_by_office_figure, "Sum of demand-minus-supply gap value across all skills, top 15 offices.")

severity_figure = px.pie(
    severity_breakdown, values="gap_rows", names="gap_severity",
    title="Gap severity distribution", hole=0.4,
)

top_skill_gaps_figure = px.bar(
    top_skill_gaps, x="total_gap_value", y="skill_name", orientation="h",
    title="Top 10 skills by gap value",
    labels={"total_gap_value": "Total gap value", "skill_name": "Skill"},
)

recommended_action_figure = px.bar(
    recommended_actions, x="recommended_action", y="gap_rows",
    title="Recommended action distribution",
    labels={"recommended_action": "Recommended action", "gap_rows": "Office x skill rows"},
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
        card("Office x skill rows", f"{int(kpis.gap_rows or 0):,}"),
        card("Offices", f"{int(kpis.offices or 0):,}"),
        card("Skills", f"{int(kpis.skills or 0):,}"),
        card("Critical gaps", f"{int(kpis.critical_gaps or 0):,}"),
        card("Avg gap value", f"{float(kpis.avg_gap_value or 0):,.2f}"),
    ))
    + "</div>"
)

trust_values = (
    ("Latest publication status", latest_audit.status if latest_audit else "NOT_AVAILABLE"),
    ("Row count", f"{int(latest_audit.row_count):,}" if latest_audit else "NOT_AVAILABLE"),
    ("Reason code", latest_audit.reason_code if latest_audit else "NOT_AVAILABLE"),
    ("Audited at", str(latest_audit.audited_at) if latest_audit else "NOT_AVAILABLE"),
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
            {"id": "gap-severity", "figure": severity_figure, "annotation": "Share of office x skill rows by gap severity."},
        ],
    },
    {
        "name": "Gap analysis",
        "visuals": [
            {"id": "gap-by-office", "figure": gap_by_office_figure, "annotation": "Total gap value by office, top 15."},
            {"id": "top-skill-gaps", "figure": top_skill_gaps_figure, "annotation": "Skills with the largest aggregate demand-supply gap."},
        ],
    },
    {
        "name": "Recommended actions",
        "visuals": [
            {"id": "recommended-actions", "figure": recommended_action_figure, "annotation": "Distribution of the pipeline's recommended action per gap row."},
        ],
    },
]

dashboard_html = render_dashboard_html(
    title="HR Workforce Gap Analytics",
    subtitle=f"Governed Gold workforce gap - {catalog}.{schema}",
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
