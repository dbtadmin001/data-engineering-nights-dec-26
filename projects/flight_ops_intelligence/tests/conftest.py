import os

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", os.sys.executable)
    builder = (
        SparkSession.builder.appName("flight_ops_intelligence-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .master("local[2]")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sql("CREATE SCHEMA IF NOT EXISTS flight_test")
    yield session
    session.stop()
