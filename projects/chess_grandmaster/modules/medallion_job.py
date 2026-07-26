from __future__ import annotations

import argparse
import json

from pyspark.sql import SparkSession

from .gold import write_gold
from .profile import write_gold_titles, write_silver_profile_history
from .silver import write_silver


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    result.add_argument("--catalog", required=True)
    result.add_argument("--schema", required=True)
    return result


def run_silver() -> None:
    args = parser().parse_args()
    spark = SparkSession.builder.getOrCreate()
    schema_name = f"{args.catalog}.{args.schema}"
    bronze_table = f"{schema_name}.chess_bronze_pubapi"
    result = {
        "games": write_silver(spark, bronze_table, schema_name),
        "player_profile_history": write_silver_profile_history(spark, bronze_table, schema_name),
    }
    print(json.dumps(result, sort_keys=True))


def run_gold() -> None:
    args = parser().parse_args()
    spark = SparkSession.builder.getOrCreate()
    schema_name = f"{args.catalog}.{args.schema}"
    result = {
        "games": write_gold(spark, f"{schema_name}.chess_silver_games", schema_name),
        "titles": write_gold_titles(
            spark, f"{schema_name}.chess_silver_player_profile_history", schema_name
        ),
    }
    print(json.dumps(result, sort_keys=True))
