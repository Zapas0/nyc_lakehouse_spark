"""Unit tests for the pure silver transforms — no I/O, tiny hand-built frames."""
import datetime as dt

from pyspark.sql import functions as F

from nyc_lakehouse.transform import silver

# One valid trip, reused as the base; each bad row perturbs exactly one field so the
# rejection reason under test is unambiguous.
_PU_JFK = 132


def _rows():
    base_pick = dt.datetime(2024, 1, 15, 10, 0, 0)
    return [
        # A: fully valid
        (1, base_pick, base_pick + dt.timedelta(minutes=20), 1, 3.0, _PU_JFK, 100, 1, "N", 15.0, 3.0, 20.0),
        # G: a second, distinct valid trip
        (2, base_pick, base_pick + dt.timedelta(minutes=10), 2, 1.5, 100, 231, 2, "N", 9.0, 0.0, 11.0),
        # F: exact duplicate of A -> must dedupe away
        (1, base_pick, base_pick + dt.timedelta(minutes=20), 1, 3.0, _PU_JFK, 100, 1, "N", 15.0, 3.0, 20.0),
        # B: impossible duration (> 24h) -> bad_duration
        (1, base_pick, base_pick + dt.timedelta(days=2), 1, 3.0, 4, 5, 1, "N", 15.0, 3.0, 20.0),
        # C: impossible distance (> 200mi) -> bad_distance
        (1, base_pick, base_pick + dt.timedelta(minutes=20), 1, 500.0, 4, 5, 1, "N", 15.0, 3.0, 20.0),
        # D: absurd fare (> 5000) -> bad_fare
        (1, base_pick, base_pick + dt.timedelta(minutes=20), 1, 3.0, 4, 5, 1, "N", 10000.0, 3.0, 20.0),
        # E: stray far-past pickup year (2002 < 2009) -> bad_date
        (1, dt.datetime(2002, 5, 1, 10, 0), dt.datetime(2002, 5, 1, 10, 20), 1, 3.0, 4, 5, 1, "N", 15.0, 3.0, 20.0),
    ]


_SCHEMA = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
    "trip_distance", "PULocationID", "DOLocationID", "payment_type",
    "store_and_fwd_flag", "fare_amount", "tip_amount", "total_amount",
]


def _df(spark):
    return spark.createDataFrame(_rows(), _SCHEMA)


def test_derived_columns(spark):
    d = silver.add_derived_columns(_df(spark)).where(F.col("PULocationID") == _PU_JFK).limit(1).collect()[0]
    assert round(d["trip_duration_min"], 1) == 20.0
    assert d["pickup_month"] == "2024-01"
    assert d["pickup_hour"] == 10
    assert d["payment_type_label"] == "credit_card"   # payment_type 1
    assert round(d["tip_pct"], 1) == 20.0             # 3 / 15 * 100


def test_payment_label_fallback(spark):
    # payment_type 2 -> cash; an unmapped code would coalesce to 'unknown'
    labels = {
        r["payment_type"]: r["payment_type_label"]
        for r in silver.add_derived_columns(_df(spark)).select("payment_type", "payment_type_label").distinct().collect()
    }
    assert labels[1] == "credit_card"
    assert labels[2] == "cash"


def test_validity_filter_keeps_only_plausible(spark):
    derived = silver.add_derived_columns(_df(spark))
    valid = derived.filter(silver.valid_trip_condition(max_year=2027))
    # A, F, G are valid (3); B/C/D/E each violate one rule
    assert valid.count() == 3


def test_trip_key_is_deterministic_and_dedupes(spark):
    keyed = silver.add_trip_key(silver.add_derived_columns(_df(spark)))
    keys = [r["trip_key"] for r in keyed.where(F.col("PULocationID") == _PU_JFK).collect()]
    # A and its duplicate F hash to the same key
    assert len(keys) >= 2 and len(set(keys)) == 1


def test_clean_trips_end_to_end(spark):
    clean = silver.clean_trips(_df(spark), max_year=2027)
    # only the two distinct valid trips survive (A/F collapse to one, plus G)
    assert clean.count() == 2
    assert clean.select("trip_key").distinct().count() == 2


def test_quality_metrics_counts_each_reason(spark):
    m = silver.quality_metrics(_df(spark), max_year=2027)
    assert m["rows_in"] == 7
    assert m["bad_duration"] == 1
    assert m["bad_distance"] == 1
    assert m["bad_fare"] == 1
    assert m["bad_date"] == 1
