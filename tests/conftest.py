import os, sys

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
sys.path.insert(0, os.path.dirname(__file__))

# SKIP_DELTA=1 runs only the tests that need no Delta jar (useful offline).
SKIP_DELTA = os.environ.get("SKIP_DELTA") == "1"
collect_ignore = ["test_loads.py"] if SKIP_DELTA else []


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    builder = (SparkSession.builder.master("local[2]")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2"))
    if not SKIP_DELTA:
        from delta import configure_spark_with_delta_pip
        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = builder.getOrCreate()
    yield session
    session.stop()


@pytest.fixture
def db(spark):
    from stocklib import loads
    spark.sql("DROP DATABASE IF EXISTS t CASCADE")
    spark.sql("CREATE DATABASE t")
    loads.create_tables(spark, "t")
    return "t"
