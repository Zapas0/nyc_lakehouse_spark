"""Shared pytest fixtures.

A single session-scoped SparkSession is started once for the whole test run (Spark
startup is the slow part). Delta isn't needed here because we only exercise the *pure*
transformation functions on tiny in-memory DataFrames — no table I/O.
"""
import os

# Spark 3.5 on Java 17+/21 reaches into sealed JDK internals; open them before the JVM boots.
os.environ.setdefault(
    "JDK_JAVA_OPTIONS",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
    "--add-opens=java.base/java.nio=ALL-UNNAMED "
    "--add-opens=java.base/java.lang=ALL-UNNAMED "
    "--add-opens=java.base/java.util=ALL-UNNAMED "
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
)

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.appName("nyc-lakehouse-tests")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
