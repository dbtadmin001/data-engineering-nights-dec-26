"""Silver layer: typed seismic events, MERGE-upserted keyed on event_id by
latest updated_time (USGS revises magnitude/location as more station data
arrives -- a later poll of the same event_id must replace, not duplicate)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROPERTIES_SCHEMA = T.StructType(
    [
        T.StructField("mag", T.DoubleType()),
        T.StructField("magType", T.StringType()),
        T.StructField("place", T.StringType()),
        T.StructField("time", T.LongType()),
        T.StructField("updated", T.LongType()),
        T.StructField("status", T.StringType()),
        T.StructField("tsunami", T.IntegerType()),
        T.StructField("alert", T.StringType()),
        T.StructField("sig", T.IntegerType()),
        T.StructField("felt", T.IntegerType()),
        T.StructField("net", T.StringType()),
    ]
)

FEATURE_SCHEMA = T.StructType(
    [
        T.StructField("id", T.StringType()),
        T.StructField("properties", PROPERTIES_SCHEMA),
        T.StructField(
            "geometry", T.StructType([T.StructField("coordinates", T.ArrayType(T.DoubleType()))])
        ),
    ]
)

SILVER_COLUMNS = [
    "event_id",
    "magnitude",
    "mag_type",
    "place",
    "event_time",
    "updated_time",
    "longitude",
    "latitude",
    "depth_km",
    "significance",
    "tsunami_flag",
    "alert_level",
    "status",
    "risk_tier",
    "felt_reports",
    "network",
]


def _risk_tier(magnitude: F.Column) -> F.Column:
    return (
        F.when(magnitude >= 8.0, F.lit("great"))
        .when(magnitude >= 7.0, F.lit("major"))
        .when(magnitude >= 6.0, F.lit("strong"))
        .when(magnitude >= 5.0, F.lit("moderate"))
        .when(magnitude >= 4.0, F.lit("light"))
        .when(magnitude.isNotNull(), F.lit("minor"))
        .otherwise(F.lit(None).cast("string"))
    )


def transform_events(bronze: DataFrame) -> DataFrame:
    parsed = bronze.withColumn("feature", F.from_json("feature_json", FEATURE_SCHEMA))
    events = parsed.select(
        F.col("feature.id").alias("event_id"),
        F.col("feature.properties.mag").alias("magnitude"),
        F.col("feature.properties.magType").alias("mag_type"),
        F.col("feature.properties.place").alias("place"),
        F.to_timestamp(F.col("feature.properties.time") / 1000).alias("event_time"),
        F.to_timestamp(F.col("feature.properties.updated") / 1000).alias("updated_time"),
        F.col("feature.geometry.coordinates").getItem(0).alias("longitude"),
        F.col("feature.geometry.coordinates").getItem(1).alias("latitude"),
        F.col("feature.geometry.coordinates").getItem(2).alias("depth_km"),
        F.col("feature.properties.sig").alias("significance"),
        F.coalesce(F.col("feature.properties.tsunami"), F.lit(0)).cast("boolean").alias(
            "tsunami_flag"
        ),
        F.col("feature.properties.alert").alias("alert_level"),
        F.col("feature.properties.status").alias("status"),
        F.col("feature.properties.felt").alias("felt_reports"),
        F.col("feature.properties.net").alias("network"),
    ).withColumn("risk_tier", _risk_tier(F.col("magnitude")))

    required = (
        F.col("event_id").isNotNull()
        & F.col("magnitude").isNotNull()
        & F.col("event_time").isNotNull()
    )
    valid = events.filter(required)

    # A single Bronze batch can contain more than one observation of the same
    # event_id (repeated polls); keep only the most-recently-updated one.
    window = Window.partitionBy("event_id").orderBy(F.col("updated_time").desc())
    return (
        valid.withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .select(*SILVER_COLUMNS)
    )


def merge_silver(spark: SparkSession, latest: DataFrame, target_table: str) -> dict:
    """Delta MERGE keyed on event_id: apply the incoming row only when its
    updated_time is newer than what is already published, so stale/duplicate
    polls are no-ops and genuine revisions replace the prior row."""
    candidate_view = "_seismic_silver_candidate"
    latest.createOrReplaceTempView(candidate_view)
    if not spark.catalog.tableExists(target_table):
        latest.limit(0).write.format("delta").mode("overwrite").saveAsTable(target_table)
    assignments = ", ".join(f"target.`{name}` = source.`{name}`" for name in SILVER_COLUMNS)
    columns = ", ".join(f"`{name}`" for name in SILVER_COLUMNS)
    values = ", ".join(f"source.`{name}`" for name in SILVER_COLUMNS)
    before = spark.table(target_table).count() if spark.catalog.tableExists(target_table) else 0
    spark.sql(
        f"""
        MERGE INTO {target_table} AS target
        USING {candidate_view} AS source
        ON target.event_id = source.event_id
        WHEN MATCHED AND source.updated_time > target.updated_time THEN UPDATE SET {assignments}
        WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})
        """
    )
    after = spark.table(target_table).count()
    return {"table": target_table, "rows_before": before, "rows_after": after}


def write_silver(spark: SparkSession, bronze_table: str, schema_name: str) -> dict:
    latest = transform_events(spark.table(bronze_table))
    target_table = f"{schema_name}.silver_seismic_events"
    result = merge_silver(spark, latest, target_table)
    result["bronze_table"] = bronze_table
    result["batch_rows"] = latest.count()
    return result
