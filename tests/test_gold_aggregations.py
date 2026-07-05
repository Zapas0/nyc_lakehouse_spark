"""Unit tests for the pure gold aggregations — tiny silver-like frames in memory."""

from nyc_lakehouse.transform import gold

_SILVER_COLS = [
    "pickup_month", "pickup_date", "pickup_hour", "PULocationID",
    "total_amount", "fare_amount", "tip_pct", "trip_distance",
    "trip_duration_min", "passenger_count", "payment_type_label",
]


def _silver(spark):
    import datetime as dt
    d = dt.date(2024, 1, 15)
    rows = [
        ("2024-01", d, 10, 132, 20.0, 15.0, 20.0, 3.0, 20.0, 1, "credit_card"),
        ("2024-01", d, 10, 132, 30.0, 25.0, 10.0, 5.0, 18.0, 2, "cash"),
        ("2024-01", d, 11, 999, 10.0, 8.0, 12.0, 1.2, 7.0, 1, "credit_card"),  # zone not in dim
    ]
    return spark.createDataFrame(rows, _SILVER_COLS)


def _zones(spark):
    return spark.createDataFrame(
        [(132, "Queens", "JFK Airport"), (100, "Manhattan", "Midtown Center")],
        ["location_id", "borough", "zone"],
    )


def test_daily_zone_metrics(spark):
    out = {
        (r["pu_borough"], r["pu_zone"]): r
        for r in gold.daily_zone_metrics(_silver(spark), _zones(spark)).collect()
    }
    jfk = out[("Queens", "JFK Airport")]
    assert jfk["trips"] == 2
    assert jfk["total_revenue"] == 50.0
    assert jfk["avg_fare"] == 20.0
    # a PULocationID missing from the dim falls back to Unknown rather than dropping
    assert ("Unknown", "Unknown") in out


def test_hourly_demand(spark):
    out = {
        (r["pickup_hour"], r["pu_borough"]): r["trips"]
        for r in gold.hourly_demand(_silver(spark), _zones(spark)).collect()
    }
    assert out[(10, "Queens")] == 2
    assert out[(11, "Unknown")] == 1


def test_payment_mix_sums_to_100(spark):
    mix = gold.payment_mix(_silver(spark))
    by_type = {r["payment_type_label"]: r for r in mix.collect()}
    assert by_type["credit_card"]["trips"] == 2
    assert by_type["cash"]["trips"] == 1
    total_pct = sum(r["pct_of_trips"] for r in mix.collect())
    assert abs(total_pct - 100.0) < 0.01
