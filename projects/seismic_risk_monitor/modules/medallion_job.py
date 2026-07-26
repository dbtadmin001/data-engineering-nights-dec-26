from __future__ import annotations

import argparse
import json
import os
import uuid

from pyspark.sql import SparkSession

from .bronze import append_bronze, to_bronze_dataframe
from .gold import write_gold
from .silver import write_silver
from .sources import UsgsFeedClient

DEFAULT_USER_AGENT = "databricks-workflows-seismic-risk-monitor/0.1 (github: alutadbt)"


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    result.add_argument("--catalog", required=True)
    result.add_argument("--schema", required=True)
    result.add_argument("--feed-variant", default="all_day")
    result.add_argument("--run-id", default=None)
    result.add_argument("--request-timeout-seconds", type=float, default=20)
    result.add_argument("--source-max-retries", type=int, default=3)
    return result


def source_probe() -> None:
    """Non-destructive connectivity check: fetch the feed, log only
    aggregate metadata -- never raw event payloads."""
    client = UsgsFeedClient(
        os.getenv("USGS_USER_AGENT", DEFAULT_USER_AGENT),
        timeout_seconds=float(os.getenv("USGS_REQUEST_TIMEOUT_SECONDS", "15")),
        max_retries=0,
    )
    resource = client.get_feed("all_day")
    metadata = (resource.payload or {}).get("metadata", {})
    print(
        json.dumps(
            {
                "status": resource.status,
                "endpoint": resource.endpoint,
                "feature_count": metadata.get("count"),
                "generated": metadata.get("generated"),
            },
            sort_keys=True,
        )
    )


def run_bronze() -> None:
    args = parser().parse_args()
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {args.catalog}.{args.schema}")
    table_name = f"{args.catalog}.{args.schema}.bronze_seismic_events"
    run_id = args.run_id or str(uuid.uuid4())

    client = UsgsFeedClient(
        os.getenv("USGS_USER_AGENT", DEFAULT_USER_AGENT),
        timeout_seconds=args.request_timeout_seconds,
        max_retries=args.source_max_retries,
    )
    resource = client.get_feed(args.feed_variant)
    features = (resource.payload or {}).get("features", [])
    incoming = to_bronze_dataframe(spark, features, args.feed_variant, run_id)
    result = append_bronze(spark, incoming, table_name)
    result.update({"run_id": run_id, "feature_count": len(features), "feed_status": resource.status})
    print(json.dumps(result, sort_keys=True))


def run_silver() -> None:
    args = parser().parse_args()
    spark = SparkSession.builder.getOrCreate()
    schema_name = f"{args.catalog}.{args.schema}"
    result = write_silver(spark, f"{schema_name}.bronze_seismic_events", schema_name)
    print(json.dumps(result, sort_keys=True))


def run_gold() -> None:
    args = parser().parse_args()
    spark = SparkSession.builder.getOrCreate()
    schema_name = f"{args.catalog}.{args.schema}"
    result = write_gold(spark, f"{schema_name}.silver_seismic_events", schema_name)
    print(json.dumps(result, sort_keys=True))
