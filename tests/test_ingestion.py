"""Unit tests for ingestion helpers that need no network."""

import pyarrow as pa
import pyarrow.parquet as pq

from nyc_lakehouse import config
from nyc_lakehouse.ingestion import landing


def test_sha256_and_row_count(tmp_path):
    # write a tiny parquet and confirm the footer-based row count + a stable digest
    table = pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    p = tmp_path / "t.parquet"
    pq.write_table(table, p)

    assert landing._row_count(p) == 3
    digest = landing._sha256(p)
    assert len(digest) == 64                 # sha256 hex
    assert digest == landing._sha256(p)      # deterministic


def test_payment_type_labels_cover_documented_codes():
    # every payment_type in the TLC data dictionary (0-6) has a human label
    for code in range(0, 7):
        assert code in config.PAYMENT_TYPE_LABELS


def test_trip_columns_are_unique_and_present():
    # the projection list should have no accidental duplicates
    assert len(config.TRIP_COLUMNS) == len(set(config.TRIP_COLUMNS))
    for required in ("tpep_pickup_datetime", "PULocationID", "fare_amount", "total_amount"):
        assert required in config.TRIP_COLUMNS
