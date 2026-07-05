"""Gold layer: analytics-ready marts built from silver.

Three marts, each keyed on a calendar grain so incremental rebuilds are partition-scoped:
  * gold_daily_zone_metrics — trips/revenue/quality by pickup date and pickup zone
  * gold_hourly_demand       — demand curve by hour-of-day and borough
  * gold_payment_mix         — payment-method share by month

Incremental strategy: the pipeline passes the set of months a batch touched; we recompute
those months from the authoritative silver table and overwrite *only* those partitions
(`replaceWhere` + dynamic partition overwrite). Re-running is therefore idempotent and a
new month never forces a full-history recompute.

Aggregation functions are pure (DataFrames in/out) for unit testing.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from nyc_lakehouse import config


def load_zone_dim(spark: SparkSession) -> DataFrame:
    """Read the taxi-zone dimension (same seed dlt loads into DuckDB) for Spark-side joins."""
    seed = "seeds/taxi_zone_lookup.csv"
    return (
        spark.read.option("header", True).csv(seed)
        .select(
            F.col("LocationID").cast("int").alias("location_id"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone"),
        )
    )


# --- pure aggregations -------------------------------------------------------
def daily_zone_metrics(silver: DataFrame, zones: DataFrame) -> DataFrame:
    """Trips, revenue, and quality metrics per pickup date x pickup zone."""
    joined = silver.join(
        zones, silver["PULocationID"] == zones["location_id"], "left"
    ).withColumn("pu_borough", F.coalesce(F.col("borough"), F.lit("Unknown"))) \
     .withColumn("pu_zone", F.coalesce(F.col("zone"), F.lit("Unknown")))

    return (
        joined.groupBy("pickup_month", "pickup_date", "pu_borough", "pu_zone")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
            F.round(F.avg("trip_distance"), 3).alias("avg_trip_distance"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("passenger_count"), 2).alias("avg_passengers"),
        )
    )


def hourly_demand(silver: DataFrame, zones: DataFrame) -> DataFrame:
    """Demand curve: trips and average fare by hour-of-day and borough."""
    joined = silver.join(
        zones, silver["PULocationID"] == zones["location_id"], "left"
    ).withColumn("pu_borough", F.coalesce(F.col("borough"), F.lit("Unknown")))
    return (
        joined.groupBy("pickup_month", "pickup_hour", "pu_borough")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance"), 3).alias("avg_trip_distance"),
        )
    )


def payment_mix(silver: DataFrame) -> DataFrame:
    """Share of trips and revenue by payment method, per month."""
    by_type = (
        silver.groupBy("pickup_month", "payment_type_label")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
        )
    )
    month_window = Window.partitionBy("pickup_month")
    return by_type.withColumn(
        "pct_of_trips",
        F.round(F.col("trips") / F.sum("trips").over(month_window) * 100.0, 2),
    )


# --- mart registry + writer --------------------------------------------------
_MARTS = {
    "gold_daily_zone_metrics": daily_zone_metrics,
    "gold_hourly_demand": hourly_demand,
    "gold_payment_mix": payment_mix,
}


def _write_mart(df: DataFrame, name: str, months: list[str]) -> int:
    """Overwrite just the given month partitions of a gold mart (idempotent, scoped)."""
    quoted = ", ".join(f"'{m}'" for m in months)
    path = str(config.GOLD_DIR / name)
    writer = df.write.format("delta").mode("overwrite").partitionBy("pickup_month")
    # If the table exists, restrict the overwrite to the affected months only.
    from delta.tables import DeltaTable

    if DeltaTable.isDeltaTable(df.sparkSession, path):
        writer = writer.option("replaceWhere", f"pickup_month IN ({quoted})")
    writer.option("mergeSchema", "true").save(path)
    return df.count()


def build_gold(spark: SparkSession, months: list[str]) -> dict:
    """Rebuild all gold marts for the given months from silver. Returns per-mart row counts."""
    silver = spark.read.format("delta").load(str(config.SILVER_DIR)).where(
        F.col("pickup_month").isin(months)
    )
    silver.cache()
    zones = load_zone_dim(spark)

    counts: dict[str, int] = {}
    for name, fn in _MARTS.items():
        mart_df = fn(silver, zones) if fn is not payment_mix else fn(silver)
        counts[name] = _write_mart(mart_df, name, months)

    silver.unpersist()
    return {"months": months, "mart_rows": counts}
