"""Silver layer: typed flight state vectors. A position report is a
point-in-time observation (not a mutable entity like a USGS earthquake) --
Silver accumulates history, deduplicating only exact (icao24, time_position)
repeats produced by overlapping polls."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Position-indexed array, per OpenSky's documented /states/all format:
# [icao24, callsign, origin_country, time_position, last_contact, longitude,
#  latitude, baro_altitude, on_ground, velocity, true_track, vertical_rate,
#  sensors, geo_altitude, squawk, spi, position_source]
STATE_VECTOR_SCHEMA = T.ArrayType(T.StringType())

SILVER_COLUMNS = [
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude_m",
    "on_ground",
    "velocity_ms",
    "true_track",
    "vertical_rate_ms",
    "geo_altitude_m",
    "squawk",
    "spi",
    "altitude_band",
]


def _altitude_band(on_ground: F.Column, baro_altitude_m: F.Column) -> F.Column:
    return (
        F.when(on_ground, F.lit("ground"))
        .when(baro_altitude_m.isNull(), F.lit("unknown"))
        .when(baro_altitude_m < 3048, F.lit("low"))
        .when(baro_altitude_m < 10668, F.lit("cruise"))
        .otherwise(F.lit("high"))
    )


def transform_states(bronze: DataFrame) -> DataFrame:
    parsed = bronze.withColumn("state", F.from_json("state_vector_json", STATE_VECTOR_SCHEMA))
    events = parsed.select(
        F.col("state").getItem(0).alias("icao24"),
        F.trim(F.col("state").getItem(1)).alias("callsign"),
        F.col("state").getItem(2).alias("origin_country"),
        F.col("state").getItem(3).cast("long").alias("time_position"),
        F.col("state").getItem(4).cast("long").alias("last_contact"),
        F.col("state").getItem(5).cast("double").alias("longitude"),
        F.col("state").getItem(6).cast("double").alias("latitude"),
        F.col("state").getItem(7).cast("double").alias("baro_altitude_m"),
        F.col("state").getItem(8).cast("boolean").alias("on_ground"),
        F.col("state").getItem(9).cast("double").alias("velocity_ms"),
        F.col("state").getItem(10).cast("double").alias("true_track"),
        F.col("state").getItem(11).cast("double").alias("vertical_rate_ms"),
        F.col("state").getItem(13).cast("double").alias("geo_altitude_m"),
        F.col("state").getItem(14).alias("squawk"),
        F.col("state").getItem(15).cast("boolean").alias("spi"),
    ).withColumn(
        "altitude_band", _altitude_band(F.col("on_ground"), F.col("baro_altitude_m"))
    )

    required = (
        F.col("icao24").isNotNull()
        & F.col("time_position").isNotNull()
        & F.col("longitude").isNotNull()
        & F.col("latitude").isNotNull()
    )
    valid = events.filter(required)
    return valid.dropDuplicates(["icao24", "time_position"]).select(*SILVER_COLUMNS)


def append_silver(spark: SparkSession, latest: DataFrame, target_table: str) -> dict:
    """Insert-only-new: a (icao24, time_position) already published is a
    duplicate observation from an overlapping poll, not a revision -- skip
    it rather than merge/overwrite."""
    candidate_view = "_flight_silver_candidate"
    latest.createOrReplaceTempView(candidate_view)
    if not spark.catalog.tableExists(target_table):
        latest.limit(0).write.format("delta").mode("overwrite").saveAsTable(target_table)
    columns = latest.columns
    col_list = ", ".join(f"`{name}`" for name in columns)
    val_list = ", ".join(f"source.`{name}`" for name in columns)
    before = spark.table(target_table).count() if spark.catalog.tableExists(target_table) else 0
    spark.sql(
        f"""
        MERGE INTO {target_table} AS target
        USING {candidate_view} AS source
        ON target.icao24 = source.icao24 AND target.time_position = source.time_position
        WHEN NOT MATCHED THEN INSERT ({col_list}) VALUES ({val_list})
        """
    )
    after = spark.table(target_table).count()
    return {"table": target_table, "rows_before": before, "rows_after": after}


def write_silver(spark: SparkSession, bronze_table: str, schema_name: str) -> dict:
    latest = transform_states(spark.table(bronze_table))
    target_table = f"{schema_name}.silver_flight_states"
    result = append_silver(spark, latest, target_table)
    result["bronze_table"] = bronze_table
    result["batch_rows"] = latest.count()
    return result
