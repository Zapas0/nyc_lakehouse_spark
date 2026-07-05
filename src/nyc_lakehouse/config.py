"""Central configuration: filesystem layout, batch definitions, and cleaning thresholds.

Everything that another module might want to tweak lives here so the transform code
stays declarative. Paths are overridable via NYC_DATA_ROOT so the same code runs from a
laptop, a container, or CI without edits.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

# --- Filesystem layout -------------------------------------------------------
# One data root, four zones underneath it. Override the root in Docker/CI with an env var.
DATA_ROOT = Path(os.environ.get("NYC_DATA_ROOT", "data")).resolve()

RAW_DIR = DATA_ROOT / "raw"                 # landed source files (Parquet), written by dlt
LAKE_DIR = DATA_ROOT / "lakehouse"          # Delta tables live here
BRONZE_DIR = LAKE_DIR / "bronze_trips"
SILVER_DIR = LAKE_DIR / "silver_trips"
GOLD_DIR = LAKE_DIR / "gold"                # one subdirectory per gold mart
WAREHOUSE_DB = DATA_ROOT / "warehouse.duckdb"   # dlt destination + DuckDB serving file

# Public NYC TLC endpoints (free, no key).
TLC_TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
TLC_ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

# --- Batch definition --------------------------------------------------------
# A "batch" is one month of trip data. The pipeline is driven one batch at a time;
# dlt tracks which months are already landed so re-runs are no-ops (incremental ingest).
DEFAULT_MONTHS = ["2024-01", "2024-02"]

# For fast local/CI runs we can process a row sample instead of the full ~3M/month.
# None => full file. Set NYC_SAMPLE_ROWS=200000 in CI for a quick, representative run.
SAMPLE_ROWS = int(os.environ["NYC_SAMPLE_ROWS"]) if os.environ.get("NYC_SAMPLE_ROWS") else None

# --- Spark sizing (kept small so it runs on a laptop / free CI runner) --------
SPARK_DRIVER_MEMORY = os.environ.get("NYC_SPARK_MEMORY", "3g")
SPARK_SHUFFLE_PARTITIONS = int(os.environ.get("NYC_SHUFFLE_PARTITIONS", "8"))


@dataclass(frozen=True)
class QualityThresholds:
    """Bounds used to reject implausible trips in the silver layer.

    These are deliberately conservative and documented in the README's Design notes.
    Each rejected row is counted (see transform.quality) rather than silently dropped.
    """
    min_trip_minutes: float = 1.0        # sub-minute trips are meter glitches
    max_trip_minutes: float = 24 * 60.0  # > 24h is a stuck meter
    min_trip_distance: float = 0.0       # negative distance is impossible
    max_trip_distance: float = 200.0     # NYC trips over 200mi are data errors
    min_fare: float = 0.0                # negative fares are refunds/errors, not trips
    max_fare: float = 5000.0             # guard against absurd fares
    min_passengers: int = 1              # 0 passengers is a missing value, clipped to null
    max_passengers: int = 8              # yellow cabs seat at most ~6-8; above is bad data
    min_year: int = 2009                 # TLC files contain stray far-past pickup stamps
    # max_year is resolved at runtime to "this year + 1" (see silver.py)


THRESHOLDS = QualityThresholds()

# NYC TLC data-dictionary mapping for payment_type -> human label.
PAYMENT_TYPE_LABELS = {
    1: "credit_card",
    2: "cash",
    3: "no_charge",
    4: "dispute",
    5: "unknown",
    6: "voided_trip",
    0: "unknown",
}

# Columns we carry from raw into silver (drop the rest; keep the raw payload in bronze).
TRIP_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count",
    "trip_distance", "RatecodeID", "store_and_fwd_flag", "PULocationID", "DOLocationID",
    "payment_type", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "Airport_fee",
]


def ensure_dirs() -> None:
    """Create the data zones if they don't exist yet."""
    for d in (RAW_DIR, LAKE_DIR, GOLD_DIR):
        d.mkdir(parents=True, exist_ok=True)
