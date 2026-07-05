"""Spark session factory wired for Delta Lake.

Isolated here so every entry point (pipeline, tests, dashboard build) gets an identically
configured session. The `--add-opens` flags are required to run Spark 3.5 on Java 17+,
which is what ships on modern base images and CI runners.
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

from nyc_lakehouse import config

# Spark 3.5 reaches into JDK internals that are sealed by default on Java 17+.
# Set this before the JVM launches or Delta operations will fail with IllegalAccess errors.
_JAVA_MODULE_OPENS = (
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
    "--add-opens=java.base/java.nio=ALL-UNNAMED "
    "--add-opens=java.base/java.lang=ALL-UNNAMED "
    "--add-opens=java.base/java.util=ALL-UNNAMED "
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED"
)


def get_spark(app_name: str = "nyc-lakehouse") -> SparkSession:
    """Return a local SparkSession with Delta Lake enabled.

    Uses `configure_spark_with_delta_pip` so the matching delta-spark jars are pulled
    automatically on first run — no manual jar management, which keeps the repo portable.
    """
    os.environ.setdefault("JDK_JAVA_OPTIONS", _JAVA_MODULE_OPENS)

    from delta import configure_spark_with_delta_pip  # imported late so tests can stub it

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", config.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", config.SPARK_SHUFFLE_PARTITIONS)
        # Let a partitioned overwrite touch only the partitions we name (incremental gold).
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Quality-of-life: quieter console, timestamp parity with the source files.
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
