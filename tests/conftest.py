"""Shared test fixtures."""

import pytest


@pytest.fixture(scope="session")
def spark():
    """Small local Spark session, shared by all tests (starting Spark is slow)."""
    from spark.local_java import use_spark_java

    use_spark_java()
    pyspark_sql = pytest.importorskip("pyspark.sql")
    session = (
        pyspark_sql.SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
