"""Ingestion layer (dlt).

dlt owns *landing and bookkeeping*, Spark owns the lakehouse transforms. Concretely, dlt:

  1. Downloads each month's trip Parquet into the raw zone, but only if it isn't already
     landed — dlt resource *state* records which months are done, so re-runs are no-ops
     (file-level incremental ingestion).
  2. Writes a merge-keyed `ingestion_manifest` audit table (one row per month: bytes, row
     count, sha256, timestamp) — the observability breadcrumb every run leaves behind.
  3. Loads the small taxi-zone lookup as a proper `dim_taxi_zone` table in DuckDB.

The heavy Parquet stays on disk as files for Spark to read into bronze; DuckDB holds only
the dimension and the audit table.
"""
from __future__ import annotations

import csv
import hashlib
from collections.abc import Iterator
from pathlib import Path

import dlt
import pendulum
import pyarrow.parquet as pq
import requests

from nyc_lakehouse import config


# --- small helpers -----------------------------------------------------------
def _download(url: str, dest: Path, timeout: tuple[int, int] = (10, 120)) -> None:
    """Stream a file to disk with a timeout and atomic rename (no half-written files)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with requests.get(url, stream=True, timeout=timeout) as r:
        r.raise_for_status()
        with open(tmp, "wb") as fh:
            for chunk in r.iter_content(chunk_size=1 << 20):  # 1 MiB chunks
                fh.write(chunk)
    tmp.rename(dest)  # atomic: readers never see a partial file


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _row_count(path: Path) -> int:
    """Read the row count from the Parquet footer without loading the data."""
    return pq.ParquetFile(path).metadata.num_rows


# --- dlt resources -----------------------------------------------------------
@dlt.resource(name="ingestion_manifest", write_disposition="merge", primary_key="month")
def trip_files(months: list[str]) -> Iterator[dict]:
    """Ensure each month's Parquet is landed; yield one manifest row per month.

    Idempotent twice over: resource state skips re-downloading a landed month, and the
    merge key (`month`) guarantees exactly one manifest row per month even across re-runs.
    """
    landed = dlt.current.resource_state().setdefault("landed_months", [])
    for month in months:
        local_path = config.RAW_DIR / f"yellow_tripdata_{month}.parquet"
        already = month in landed and local_path.exists()
        if not local_path.exists():
            _download(config.TLC_TRIP_URL.format(month=month), local_path)
        if month not in landed:
            landed.append(month)
        # Emit/refresh the audit row (skipped entirely only when nothing changed).
        if not already:
            yield {
                "month": month,
                "source_url": config.TLC_TRIP_URL.format(month=month),
                "local_path": str(local_path),
                "size_bytes": local_path.stat().st_size,
                "row_count": _row_count(local_path),
                "sha256": _sha256(local_path),
                "landed_at": pendulum.now("UTC"),
            }


@dlt.resource(name="dim_taxi_zone", write_disposition="replace")
def taxi_zones() -> Iterator[dict]:
    """Load the taxi-zone lookup (263 zones) as a dimension. Prefers the local seed."""
    seed = Path("seeds/taxi_zone_lookup.csv")
    if not seed.exists():
        seed = config.RAW_DIR / "taxi_zone_lookup.csv"
        if not seed.exists():
            _download(config.TLC_ZONE_URL, seed)
    with open(seed, newline="") as fh:
        for row in csv.DictReader(fh):
            yield {
                "location_id": int(row["LocationID"]),
                "borough": row["Borough"],
                "zone": row["Zone"],
                "service_zone": row["service_zone"],
            }


# --- entry point -------------------------------------------------------------
def run_ingestion(months: list[str] | None = None) -> dict:
    """Land the given months and refresh the zone dimension. Returns a small run summary."""
    months = months or config.DEFAULT_MONTHS
    config.ensure_dirs()

    pipeline = dlt.pipeline(
        pipeline_name="nyc_ingestion",
        destination=dlt.destinations.duckdb(str(config.WAREHOUSE_DB)),
        dataset_name="nyc_raw",
        progress="log",
    )

    load_info = pipeline.run([trip_files(months), taxi_zones()])
    # Surface a compact summary the orchestrator can log.
    return {
        "months_requested": months,
        "dataset": "nyc_raw",
        "warehouse": str(config.WAREHOUSE_DB),
        "load_id": load_info.loads_ids[0] if load_info.loads_ids else None,
    }


if __name__ == "__main__":
    import sys

    requested = sys.argv[1:] or None
    print(run_ingestion(requested))
