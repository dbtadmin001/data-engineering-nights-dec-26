# Databricks notebook source
# MAGIC %md
# MAGIC # Programme Funding Reconciliation dashboard
# MAGIC
# MAGIC **Purpose:** Publish the decision view after the Gold WAP step succeeds:
# MAGIC committed vs. received funding by programme/sector/donor type, and a
# MAGIC publication-audit trust panel.
# MAGIC
# MAGIC **Inputs:** `gold_fact_contributions`, `gold_programme_fy_summary`,
# MAGIC `gold_publication_audit`.
# MAGIC
# MAGIC **Processing:** Reads the governed Gold tables, aggregates in SQL, and
# MAGIC renders Plotly-backed analytical pages as HTML.
# MAGIC
# MAGIC **Expected outputs:** A Plotly HTML dashboard with funding KPIs, committed
# MAGIC vs. received by sector, top programmes, donor-type mix, and the latest
# MAGIC publication status/row count/timestamp.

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

from projects.programme_funding_reconciliation.modules.dashboard import render_dashboard_html

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog")
dbutils.widgets.text("schema", "medallion", "Schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
if not catalog:
    raise ValueError("catalog widget is required")

fact = spark.table(f"{catalog}.{schema}.gold_fact_contributions")
summary = spark.table(f"{catalog}.{schema}.gold_programme_fy_summary")
audit = spark.table(f"{catalog}.{schema}.gold_publication_audit")
fact.createOrReplaceTempView("_dashboard_gold_fact")
summary.createOrReplaceTempView("_dashboard_gold_summary")

# COMMAND ----------

kpis = spark.sql(
    """
    SELECT
      SUM(total_committed_usd) AS total_committed_usd,
      SUM(total_received_usd) AS total_received_usd,
      SUM(contribution_count) AS contribution_count,
      COUNT(DISTINCT programme_id) AS programmes
    FROM _dashboard_gold_summary
    """
).collect()[0]

committed_vs_received_by_sector = spark.sql(
    """
    SELECT f.sector,
           SUM(s.total_committed_usd) AS total_committed_usd,
           SUM(s.total_received_usd) AS total_received_usd
    FROM _dashboard_gold_summary s
    JOIN (SELECT DISTINCT programme_id, sector FROM _dashboard_gold_fact) f
      ON s.programme_id = f.programme_id
    GROUP BY f.sector
    ORDER BY total_committed_usd DESC
    """
).toPandas()

top_programmes = spark.sql(
    """
    SELECT f.programme_name, SUM(s.total_received_usd) AS total_received_usd
    FROM _dashboard_gold_summary s
    JOIN (SELECT DISTINCT programme_id, programme_name FROM _dashboard_gold_fact) f
      ON s.programme_id = f.programme_id
    GROUP BY f.programme_name
    ORDER BY total_received_usd DESC
    LIMIT 10
    """
).toPandas()

donor_type_mix = spark.sql(
    """
    SELECT donor_type, ROUND(SUM(amount_usd), 2) AS total_amount_usd
    FROM _dashboard_gold_fact
    GROUP BY donor_type
    ORDER BY total_amount_usd DESC
    """
).toPandas()

status_breakdown = spark.sql(
    """
    SELECT status, COUNT(*) AS contribution_count, ROUND(SUM(amount_usd), 2) AS total_amount_usd
    FROM _dashboard_gold_fact
    GROUP BY status
    ORDER BY total_amount_usd DESC
    """
).toPandas()

fiscal_year_trend = spark.sql(
    """
    SELECT fiscal_year_norm, SUM(total_committed_usd) AS total_committed_usd, SUM(total_received_usd) AS total_received_usd
    FROM _dashboard_gold_summary
    WHERE fiscal_year_norm IS NOT NULL
    GROUP BY fiscal_year_norm
    ORDER BY fiscal_year_norm
    """
).toPandas()

latest_audit_rows = audit.orderBy(F.desc("audited_at")).limit(1).collect()
latest_audit = latest_audit_rows[0] if latest_audit_rows else None

# COMMAND ----------

committed_received_figure = px.bar(
    committed_vs_received_by_sector, x="sector", y=["total_committed_usd", "total_received_usd"],
    barmode="group", title="Committed vs. received by sector",
    labels={"sector": "Sector", "value": "USD"},
)

top_programmes_figure = px.bar(
    top_programmes, x="total_received_usd", y="programme_name", orientation="h",
    title="Top 10 programmes by received funding",
    labels={"total_received_usd": "Total received (USD)", "programme_name": "Programme"},
)

donor_type_figure = px.pie(donor_type_mix, values="total_amount_usd", names="donor_type", title="Funding by donor type", hole=0.4)

status_figure = px.bar(
    status_breakdown, x="status", y="total_amount_usd", title="Contribution amount by status",
    labels={"status": "Status", "total_amount_usd": "Total amount (USD)"},
)

fiscal_year_figure = px.line(
    fiscal_year_trend, x="fiscal_year_norm", y=["total_committed_usd", "total_received_usd"],
    markers=True, title="Committed vs. received by fiscal year",
    labels={"fiscal_year_norm": "Fiscal year", "value": "USD"},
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
        card("Total committed", f"${float(kpis.total_committed_usd or 0):,.2f}"),
        card("Total received", f"${float(kpis.total_received_usd or 0):,.2f}"),
        card("Contributions", f"{int(kpis.contribution_count or 0):,}"),
        card("Programmes", f"{int(kpis.programmes or 0):,}"),
    ))
    + "</div>"
)

trust_values = (
    ("Latest publication status", latest_audit.status if latest_audit else "NOT_AVAILABLE"),
    ("Reason code", latest_audit.reason_code if latest_audit else "NOT_AVAILABLE"),
    ("Row count", f"{int(latest_audit.row_count):,}" if latest_audit else "NOT_AVAILABLE"),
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
            {"id": "donor-type-mix", "figure": donor_type_figure, "annotation": "Funding mix by donor type."},
        ],
    },
    {
        "name": "Programme funding",
        "visuals": [
            {"id": "committed-vs-received-by-sector", "figure": committed_received_figure, "annotation": "Committed vs. received funding, by sector."},
            {"id": "top-programmes", "figure": top_programmes_figure, "annotation": "Programmes ranked by total received funding."},
        ],
    },
    {
        "name": "Reconciliation",
        "visuals": [
            {"id": "status-breakdown", "figure": status_figure, "annotation": "Contribution amount by committed/received status."},
            {"id": "fiscal-year-trend", "figure": fiscal_year_figure, "annotation": "Committed vs. received funding by fiscal year."},
        ],
    },
]

dashboard_html = render_dashboard_html(
    title="Programme Funding Reconciliation",
    subtitle=f"Governed Gold funding overview - {catalog}.{schema}",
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
