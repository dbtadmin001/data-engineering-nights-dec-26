"""Gold layer: current-position snapshot, country activity, altitude bands."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def build_activity_snapshot(silver: DataFrame) -> DataFrame:
    """Most recent known position per aircraft currently in view."""
    window = Window.partitionBy("icao24").orderBy(F.col("time_position").desc())
    return (
        silver.withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


def build_country_activity(snapshot: DataFrame) -> DataFrame:
    return (
        snapshot.groupBy("origin_country")
        .agg(F.count("icao24").alias("aircraft_count"))
        .orderBy(F.desc("aircraft_count"))
    )


def build_altitude_bands(snapshot: DataFrame) -> DataFrame:
    return (
        snapshot.groupBy("altitude_band")
        .agg(F.count("icao24").alias("aircraft_count"))
        .orderBy(F.desc("aircraft_count"))
    )


def write_gold(spark: SparkSession, silver_table: str, schema_name: str) -> dict:
    silver = spark.table(silver_table)
    snapshot = build_activity_snapshot(silver)
    products = {
        "gold_flight_activity_snapshot": snapshot,
        "gold_country_activity": build_country_activity(snapshot),
        "gold_altitude_bands": build_altitude_bands(snapshot),
    }
    rows = {}
    for table, dataframe in products.items():
        table_name = f"{schema_name}.{table}"
        dataframe.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).saveAsTable(table_name)
        rows[table] = dataframe.count()
    return {"silver_table": silver_table, "gold_rows": rows}
