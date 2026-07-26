"""Player profile SCD Type 2 history and title-change detection.

Completes REQUIREMENTS.md's "SCD Type 2 player profile history" requirement.
Bronze `record_type = 'profile'` rows (one observation per ingestion run,
already produced by bronze_job.py::main() -> _iter_profiles) are collapsed
into version boundaries wherever `title` or `status` actually changes, per
docs/PLAYER_PROFILE_HISTORY.md.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROFILE_SCHEMA = T.StructType(
    [
        T.StructField("username", T.StringType()),
        T.StructField("player_id", T.LongType()),
        T.StructField("title", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("followers", T.LongType()),
        T.StructField("league", T.StringType()),
    ]
)


def transform_profiles(bronze: DataFrame) -> DataFrame:
    """Build the SCD2 profile history table: one row per (username, version),
    versioned only where title or status actually changes between
    consecutive observations -- not one row per ingestion run."""
    parsed = bronze.filter(F.col("record_type") == "profile").withColumn(
        "profile", F.from_json("payload_json", PROFILE_SCHEMA)
    )
    observations = parsed.select(
        F.lower(F.col("profile.username")).alias("target_username"),
        F.col("profile.player_id").alias("player_id"),
        F.col("profile.title").alias("title"),
        F.col("profile.status").alias("status"),
        F.col("profile.followers").alias("followers"),
        F.col("profile.league").alias("league"),
        F.col("ingested_at").alias("observed_at"),
    )

    change_window = Window.partitionBy("target_username").orderBy("observed_at")
    changed = (
        observations.withColumn("_prev_title", F.lag("title").over(change_window))
        .withColumn("_prev_status", F.lag("status").over(change_window))
        .filter(
            F.col("_prev_title").isNull()
            | ~F.col("title").eqNullSafe(F.col("_prev_title"))
            | ~F.col("status").eqNullSafe(F.col("_prev_status"))
        )
        .drop("_prev_title", "_prev_status")
    )

    version_window = Window.partitionBy("target_username").orderBy("observed_at")
    return (
        changed.withColumn("effective_start", F.col("observed_at"))
        .withColumn("effective_end", F.lead("observed_at").over(version_window))
        .withColumn("version_rank", F.row_number().over(version_window))
        .withColumn("is_current", F.col("effective_end").isNull())
    )


def build_title_history(silver_profile_history: DataFrame) -> DataFrame:
    """One row per detected title transition (including the first-observed
    title), excluding version boundaries caused only by a status change."""
    window = Window.partitionBy("target_username").orderBy("effective_start")
    return (
        silver_profile_history.withColumn("previous_title", F.lag("title").over(window))
        .filter(~F.col("title").eqNullSafe(F.col("previous_title")))
        .select(
            "target_username",
            "previous_title",
            F.col("title").alias("new_title"),
            F.col("effective_start").alias("changed_at"),
        )
    )


def build_current_titles(silver_profile_history: DataFrame) -> DataFrame:
    """One row per player: their latest known title/status snapshot."""
    return silver_profile_history.filter(F.col("is_current")).select(
        "target_username", "player_id", "title", "status", "followers", "league",
        F.col("effective_start").alias("as_of"),
    )


def write_silver_profile_history(spark: SparkSession, bronze_table: str, schema_name: str) -> dict:
    silver = transform_profiles(spark.table(bronze_table))
    silver_table = f"{schema_name}.chess_silver_player_profile_history"
    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        silver_table
    )
    return {"silver_table": silver_table, "silver_rows": silver.count()}


def write_gold_titles(spark: SparkSession, silver_profile_history_table: str, schema_name: str) -> dict:
    silver = spark.table(silver_profile_history_table)
    title_history = build_title_history(silver)
    current_titles = build_current_titles(silver)
    title_history_table = f"{schema_name}.chess_gold_title_history"
    current_titles_table = f"{schema_name}.chess_gold_current_titles"
    title_history.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(title_history_table)
    current_titles.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(current_titles_table)
    return {
        "title_history_table": title_history_table,
        "title_history_rows": title_history.count(),
        "current_titles_table": current_titles_table,
        "current_titles_rows": current_titles.count(),
    }
