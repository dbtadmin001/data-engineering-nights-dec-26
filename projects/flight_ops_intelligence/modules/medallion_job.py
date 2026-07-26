from __future__ import annotations

import argparse
import json
import os
import uuid

from pyspark.sql import SparkSession

from .bronze import append_bronze, to_bronze_dataframe
from .gold import write_gold
from .silver import write_silver
from .sources import BoundingBox, OpenSkyClient

DEFAULT_USER_AGENT = "databricks-workflows-flight-ops-intelligence/0.1 (github: alutadbt)"


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    result.add_argument("--catalog", required=True)
    result.add_argument("--schema", required=True)
    result.add_argument("--lamin", type=float, default=45.8389)
    result.add_argument("--lomin", type=float, default=5.9962)
    result.add_argument("--lamax", type=float, default=47.8229)
    result.add_argument("--lomax", type=float, default=10.5226)
    result.add_argument("--run-id", default=None)
    result.add_argument("--request-timeout-seconds", type=float, default=20)
    result.add_argument("--source-max-retries", type=int, default=3)
    return result


def _bounding_box(args: argparse.Namespace) -> BoundingBox:
    return BoundingBox(lamin=args.lamin, lomin=args.lomin, lamax=args.lamax, lomax=args.lomax)


def source_probe() -> None:
    """Non-destructive connectivity check: fetch current states for the
    default bounding box, log only aggregate counts -- never raw state
    vectors."""
    client = OpenSkyClient(
        os.getenv("OPENSKY_USER_AGENT", DEFAULT_USER_AGENT),
        timeout_seconds=float(os.getenv("OPENSKY_REQUEST_TIMEOUT_SECONDS", "15")),
        max_retries=0,
    )
    args = parser().parse_args([])
    resource = client.get_states(_bounding_box(args))
    print(
        json.dumps(
            {
                "status": resource.status,
                "endpoint": resource.endpoint,
                "aircraft_count": len(resource.states or []),
                "feed_time": resource.time,
            },
            sort_keys=True,
        )
    )


def run_bronze() -> None:
    args = parser().parse_args()
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {args.catalog}.{args.schema}")
    table_name = f"{args.catalog}.{args.schema}.bronze_flight_states"
    run_id = args.run_id or str(uuid.uuid4())

    client = OpenSkyClient(
        os.getenv("OPENSKY_USER_AGENT", DEFAULT_USER_AGENT),
        timeout_seconds=args.request_timeout_seconds,
        max_retries=args.source_max_retries,
    )
    bbox = _bounding_box(args)
    resource = client.get_states(bbox)
    states = resource.states or []
    bbox_label = f"{bbox.lamin},{bbox.lomin},{bbox.lamax},{bbox.lomax}"
    incoming = to_bronze_dataframe(spark, states, bbox_label, run_id)
    result = append_bronze(spark, incoming, table_name)
    result.update({"run_id": run_id, "aircraft_count": len(states), "feed_status": resource.status})
    print(json.dumps(result, sort_keys=True))


def run_silver() -> None:
    args = parser().parse_args()
    spark = SparkSession.builder.getOrCreate()
    schema_name = f"{args.catalog}.{args.schema}"
    result = write_silver(spark, f"{schema_name}.bronze_flight_states", schema_name)
    print(json.dumps(result, sort_keys=True))


def run_gold() -> None:
    args = parser().parse_args()
    spark = SparkSession.builder.getOrCreate()
    schema_name = f"{args.catalog}.{args.schema}"
    result = write_gold(spark, f"{schema_name}.silver_flight_states", schema_name)
    print(json.dumps(result, sort_keys=True))
