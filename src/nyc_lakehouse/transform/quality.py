"""Post-build data-quality contracts.

These are assertions about a *built* layer — the guardrails that catch a broken transform
before it reaches the dashboard. Each check returns a structured result; the pipeline logs
them and (optionally) fails the run if a critical one breaks. Kept separate from the
transforms so they read as an independent contract, and so tests can call them directly.
"""
from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from nyc_lakehouse import config


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str

    def __str__(self) -> str:  # compact log line
        return f"[{'PASS' if self.passed else 'FAIL'}] {self.name}: {self.detail}"


def check_silver(spark: SparkSession) -> list[CheckResult]:
    """Contracts the silver table must satisfy."""
    df = spark.read.format("delta").load(str(config.SILVER_DIR))
    total = df.count()
    results: list[CheckResult] = []

    # 1. trip_key is unique (dedup + merge worked)
    distinct_keys = df.select("trip_key").distinct().count()
    results.append(
        CheckResult(
            "silver_trip_key_unique",
            distinct_keys == total,
            f"{distinct_keys} distinct keys of {total} rows",
        )
    )

    # 2. no non-positive durations survived cleaning
    bad_dur = df.where(F.col("trip_duration_min") <= 0).count()
    results.append(
        CheckResult("silver_positive_duration", bad_dur == 0, f"{bad_dur} non-positive rows")
    )

    # 3. key columns are non-null
    null_keys = df.where(
        F.col("pickup_ts").isNull() | F.col("pickup_month").isNull()
    ).count()
    results.append(
        CheckResult("silver_keys_not_null", null_keys == 0, f"{null_keys} null-key rows")
    )
    return results


def check_gold(spark: SparkSession) -> list[CheckResult]:
    """Contracts the gold marts must satisfy."""
    results: list[CheckResult] = []

    daily = spark.read.format("delta").load(str(config.GOLD_DIR / "gold_daily_zone_metrics"))
    neg_rev = daily.where(F.col("total_revenue") < 0).count()
    results.append(
        CheckResult("gold_no_negative_revenue", neg_rev == 0, f"{neg_rev} negative-revenue rows")
    )

    # payment mix shares must sum to ~100% per month
    mix = spark.read.format("delta").load(str(config.GOLD_DIR / "gold_payment_mix"))
    off = (
        mix.groupBy("pickup_month")
        .agg(F.sum("pct_of_trips").alias("total_pct"))
        .where(F.abs(F.col("total_pct") - 100.0) > 0.5)
        .count()
    )
    results.append(
        CheckResult("gold_payment_mix_sums_100", off == 0, f"{off} months off by >0.5pp")
    )
    return results
