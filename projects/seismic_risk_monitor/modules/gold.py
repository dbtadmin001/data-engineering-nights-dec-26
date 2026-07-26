"""Gold layer: seismic activity rollups, risk watch list, regional summary."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

HIGH_RISK_TIERS = ("moderate", "strong", "major", "great")


def build_activity_daily(silver: DataFrame) -> DataFrame:
    return (
        silver.withColumn("event_date", F.to_date("event_time"))
        .groupBy("event_date", "risk_tier")
        .agg(
            F.count("event_id").alias("event_count"),
            F.round(F.avg("magnitude"), 2).alias("avg_magnitude"),
            F.round(F.max("magnitude"), 2).alias("max_magnitude"),
        )
    )


def build_high_risk_events(silver: DataFrame) -> DataFrame:
    return silver.filter(
        F.col("risk_tier").isin(*HIGH_RISK_TIERS)
        | F.col("tsunami_flag")
        | F.col("alert_level").isNotNull()
    ).select(
        "event_id",
        "magnitude",
        "risk_tier",
        "place",
        "event_time",
        "updated_time",
        "longitude",
        "latitude",
        "depth_km",
        "tsunami_flag",
        "alert_level",
        "significance",
    )


def _region(place: F.Column) -> F.Column:
    """USGS `place` is free text (e.g. "126 km E of Chalkyitsik, Alaska" or
    "South Sandwich Islands region"). Take the text after the last comma as
    a coarse region label, falling back to the full string when there is no
    comma. A documented simplification, not a geocoding service."""
    return F.coalesce(F.trim(F.element_at(F.split(place, ","), -1)), place)


def build_regional_summary(silver: DataFrame) -> DataFrame:
    return (
        silver.withColumn("region", _region(F.col("place")))
        .groupBy("region")
        .agg(
            F.count("event_id").alias("event_count"),
            F.round(F.max("magnitude"), 2).alias("max_magnitude"),
        )
        .orderBy(F.desc("event_count"))
    )


def write_gold(spark: SparkSession, silver_table: str, schema_name: str) -> dict:
    silver = spark.table(silver_table)
    products = {
        "gold_seismic_activity_daily": build_activity_daily(silver),
        "gold_high_risk_events": build_high_risk_events(silver),
        "gold_regional_summary": build_regional_summary(silver),
    }
    rows = {}
    for table, dataframe in products.items():
        table_name = f"{schema_name}.{table}"
        dataframe.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(table_name)
        rows[table] = dataframe.count()
    return {"silver_table": silver_table, "gold_rows": rows}
