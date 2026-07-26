"""Bronze layer: raw USGS GeoJSON feature ingestion. Append-only immutable
log -- revisions of the same event_id across polls are all retained; Silver
is responsible for keeping only the latest-updated version per event."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), False),
        T.StructField("feature_json", T.StringType(), False),
        T.StructField("source_feed", T.StringType(), False),
        T.StructField("run_id", T.StringType(), False),
        T.StructField("ingested_at", T.TimestampType(), False),
    ]
)


def to_bronze_dataframe(
    spark: SparkSession, features: list[dict], source_feed: str, run_id: str
) -> DataFrame:
    ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (
            feature["id"],
            json.dumps(feature, sort_keys=True, separators=(",", ":")),
            source_feed,
            run_id,
            ingested_at,
        )
        for feature in features
        if feature.get("id")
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
