"""Silver layer: clean, conform, deduplicate, and upsert trips.

Silver is the trustworthy, analytics-grade trip table. This module:
  * casts and derives columns (duration, speed, tip %, calendar parts, payment labels),
  * rejects implausible rows against documented thresholds — and *counts* every rejection
    by reason so the run emits real data-quality metrics rather than dropping silently,
  * builds a deterministic `trip_key` (the source has no natural key) and deduplicates,
  * MERGEs into the silver Delta table on that key, so re-running a batch is idempotent.

The transformation functions are pure (DataFrame in, DataFrame out) so they can be unit
tested on tiny hand-built frames without any I/O — see tests/test_silver_transforms.py.
"""
from __future__ import annotations

import datetime as dt

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from nyc_lakehouse import config
from nyc_lakehouse.config import THRESHOLDS

# The natural columns that identify a trip; hashed into a surrogate key for dedup/merge.
_KEY_COLS = [
    "VendorID", "pickup_ts", "dropoff_ts",
    "PULocationID", "DOLocationID", "trip_distance", "total_amount",
]


def add_derived_columns(df: DataFrame) -> DataFrame:
    """Add timestamps, calendar parts, duration/speed/tip metrics, and cleaned categoricals."""
    payment_map = F.create_map(
        [F.lit(x) for kv in config.PAYMENT_TYPE_LABELS.items() for x in kv]
    )
    out = (
        df.withColumn("pickup_ts", F.col("tpep_pickup_datetime").cast("timestamp"))
        .withColumn("dropoff_ts", F.col("tpep_dropoff_datetime").cast("timestamp"))
        .withColumn(
            "trip_duration_min",
            (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 60.0,
        )
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_month", F.date_format("pickup_ts", "yyyy-MM"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        # speed = distance / hours; null when duration is non-positive (avoid divide-by-zero)
        .withColumn(
            "avg_speed_mph",
            F.when(
                F.col("trip_duration_min") > 0,
                F.col("trip_distance") / (F.col("trip_duration_min") / 60.0),
            ).otherwise(F.lit(None)),
        )
        # tip % of fare; null when fare is non-positive
        .withColumn(
            "tip_pct",
            F.when(
                F.col("fare_amount") > 0,
                F.round(F.col("tip_amount") / F.col("fare_amount") * 100.0, 2),
            ).otherwise(F.lit(None)),
        )
        # clip passenger_count to a sane range, else null (missing value, not a real 0)
        .withColumn(
            "passenger_count",
            F.when(
                F.col("passenger_count").between(
                    THRESHOLDS.min_passengers, THRESHOLDS.max_passengers
                ),
                F.col("passenger_count"),
            ).otherwise(F.lit(None)),
        )
        .withColumn(
            "store_and_fwd_flag",
            F.when(F.col("store_and_fwd_flag").isin("Y", "N"), F.col("store_and_fwd_flag"))
            .otherwise(F.lit(None)),
        )
        .withColumn(
            "payment_type_label",
            F.coalesce(payment_map[F.col("payment_type")], F.lit("unknown")),
        )
    )
    return out


def valid_trip_condition(max_year: int) -> Column:
    """Boolean column: True for rows that pass every plausibility rule."""
    t = THRESHOLDS
    return (
        F.col("pickup_ts").isNotNull()
        & F.col("dropoff_ts").isNotNull()
        & F.col("trip_duration_min").between(t.min_trip_minutes, t.max_trip_minutes)
        & F.col("trip_distance").between(t.min_trip_distance, t.max_trip_distance)
        & F.col("fare_amount").between(t.min_fare, t.max_fare)
        & (F.col("total_amount") >= 0)
        & (F.year("pickup_ts").between(t.min_year, max_year))
    )


def add_trip_key(df: DataFrame) -> DataFrame:
    """Add a deterministic surrogate key so we can dedup and MERGE without a natural id."""
    return df.withColumn(
        "trip_key",
        F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in _KEY_COLS]), 256),
    )


def clean_trips(df: DataFrame, max_year: int | None = None) -> DataFrame:
    """Full bronze->silver transformation: select, derive, validate, key, dedupe."""
    max_year = max_year or (dt.date.today().year + 1)
    selected = df.select(*[c for c in config.TRIP_COLUMNS if c in df.columns])
    derived = add_derived_columns(selected)
    valid = derived.filter(valid_trip_condition(max_year))
    keyed = add_trip_key(valid)
    return keyed.dropDuplicates(["trip_key"])


def quality_metrics(df: DataFrame, max_year: int | None = None) -> dict:
    """Count rejections by reason in a single pass over the derived frame."""
    max_year = max_year or (dt.date.today().year + 1)
    t = THRESHOLDS
    derived = add_derived_columns(
        df.select(*[c for c in config.TRIP_COLUMNS if c in df.columns])
    )
    agg = derived.select(
        F.count("*").alias("rows_in"),
        F.sum(
            (~F.col("trip_duration_min").between(t.min_trip_minutes, t.max_trip_minutes)).cast("int")
        ).alias("bad_duration"),
        F.sum(
            (~F.col("trip_distance").between(t.min_trip_distance, t.max_trip_distance)).cast("int")
        ).alias("bad_distance"),
        F.sum((~F.col("fare_amount").between(t.min_fare, t.max_fare)).cast("int")).alias("bad_fare"),
        F.sum((~F.year("pickup_ts").between(t.min_year, max_year)).cast("int")).alias("bad_date"),
    ).collect()[0]
    return {k: (agg[k] or 0) for k in agg.asDict()}


def build_silver(spark: SparkSession, month: str) -> dict:
    """Read bronze for `month`, clean it, and MERGE into the silver table. Returns metrics."""
    bronze = spark.read.format("delta").load(str(config.BRONZE_DIR)).where(
        F.col("_batch_month") == month
    )
    bronze.cache()

    metrics = quality_metrics(bronze)
    clean = clean_trips(bronze).cache()
    rows_out = clean.count()
    # Which calendar months did this batch actually land? (TLC files carry stray months.)
    affected_months = sorted(r.pickup_month for r in clean.select("pickup_month").distinct().collect())

    if DeltaTable.isDeltaTable(spark, str(config.SILVER_DIR)):
        target = DeltaTable.forPath(spark, str(config.SILVER_DIR))
        (
            target.alias("t")
            .merge(
                clean.alias("s"),
                # include pickup_month to let Delta prune partitions during the merge
                "t.trip_key = s.trip_key AND t.pickup_month = s.pickup_month",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            clean.write.format("delta")
            .partitionBy("pickup_month")
            .save(str(config.SILVER_DIR))
        )

    clean.unpersist()
    bronze.unpersist()
    metrics.update(
        {
            "month": month,
            "rows_out": rows_out,
            "affected_months": affected_months,
            "rows_rejected": metrics["rows_in"] - rows_out,
            "reject_rate_pct": round(
                (metrics["rows_in"] - rows_out) / metrics["rows_in"] * 100.0, 3
            )
            if metrics["rows_in"]
            else 0.0,
        }
    )
    return metrics
