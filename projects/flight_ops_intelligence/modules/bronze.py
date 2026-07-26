"""Bronze layer: raw OpenSky state vector ingestion. Append-only immutable
log -- each poll's position reports are all retained (a time_position is a
point-in-time observation, not a mutable entity)."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("icao24", T.StringType(), False),
        T.StructField("time_position", T.LongType(), True),
        T.StructField("state_vector_json", T.StringType(), False),
        T.StructField("bounding_box", T.StringType(), True),
        T.StructField("run_id", T.StringType(), False),
        T.StructField("ingested_at", T.TimestampType(), False),
    ]
)


def to_bronze_dataframe(
    spark: SparkSession,
    states: list[list],
    bounding_box: str | None,
    run_id: str,
) -> DataFrame:
    ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (
            state[0],
            state[3],
            json.dumps(state, separators=(",", ":")),
            bounding_box,
            run_id,
            ingested_at,
        )
        for state in states
        if state and state[0]
    ]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def append_bronze(spark: SparkSession, incoming: DataFrame, table_name: str) -> dict:
    before = spark.table(table_name).count() if spark.catalog.tableExists(table_name) else 0
    incoming.write.format("delta").mode("append").saveAsTable(table_name)
    after = spark.table(table_name).count()
    return {
        "table": table_name,
        "rows_before": before,
        "rows_after": after,
        "rows_inserted": after - before,
    }
