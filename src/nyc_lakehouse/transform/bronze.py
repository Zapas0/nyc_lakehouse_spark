"""Bronze layer: land raw trip Parquet into Delta, faithfully.

Bronze is the immutable record of *what arrived*. We do not clean here — we only add
ingestion metadata and persist as Delta so downstream layers (and audits) have a stable,
queryable copy. Writing with `replaceWhere` on the batch partition makes a re-run of the
same month overwrite just that partition, so bronze is idempotent per batch.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from nyc_lakehouse import config


def build_bronze(spark: SparkSession, month: str) -> int:
    """Read the landed Parquet for `month` and write/replace its bronze partition.

    Returns the number of rows written for the batch.
    """
    raw_path = config.RAW_DIR / f"yellow_tripdata_{month}.parquet"
    if not raw_path.exists():
        raise FileNotFoundError(
            f"Raw file for {month} not found at {raw_path}. Run ingestion first."
        )

    df: DataFrame = spark.read.parquet(str(raw_path))

    if config.SAMPLE_ROWS:
        # Deterministic-ish sample for fast local/CI runs; full file otherwise.
        df = df.limit(config.SAMPLE_ROWS)

    bronze = (
        df.withColumn("_batch_month", F.lit(month))
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
    )

    (
        bronze.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_month")
        .option("replaceWhere", f"_batch_month = '{month}'")  # idempotent: only this batch
        .option("mergeSchema", "true")                        # tolerate month-to-month drift
        .save(str(config.BRONZE_DIR))
    )

    return spark.read.format("delta").load(str(config.BRONZE_DIR)).where(
        F.col("_batch_month") == month
    ).count()
