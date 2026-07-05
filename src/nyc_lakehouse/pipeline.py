"""End-to-end orchestrator.

Drives the medallion pipeline one batch (month) at a time:

    ingest (dlt) -> bronze -> silver -> gold -> quality contracts -> register serving views

Each stage logs a compact structured line so a run reads like an audit trail. The gold step
rebuilds only the months the batch touched (reported by silver), keeping incremental runs
cheap. Usage:

    python -m nyc_lakehouse.pipeline                     # default months, full pipeline
    python -m nyc_lakehouse.pipeline --months 2024-01    # a single batch
    python -m nyc_lakehouse.pipeline --skip-ingest       # reuse already-landed files
"""
from __future__ import annotations

import argparse
import logging
import time

from nyc_lakehouse import config
from nyc_lakehouse.ingestion.landing import run_ingestion
from nyc_lakehouse.serving import duckdb_serve
from nyc_lakehouse.transform import gold, quality, silver
from nyc_lakehouse.transform.bronze import build_bronze
from nyc_lakehouse.transform.spark_session import get_spark

log = logging.getLogger("nyc_lakehouse")


def _setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s  %(levelname)-5s  %(message)s",
        datefmt="%H:%M:%S",
    )


def run_batch(spark, month: str) -> dict:
    """Run bronze->silver->gold->quality for one month. Returns a summary dict."""
    t0 = time.time()

    bronze_rows = build_bronze(spark, month)
    log.info("bronze  %s: %s rows landed", month, f"{bronze_rows:,}")

    s = silver.build_silver(spark, month)
    log.info(
        "silver  %s: %s/%s kept (%.2f%% rejected) | bad_dur=%s bad_dist=%s bad_fare=%s bad_date=%s",
        month, f"{s['rows_out']:,}", f"{s['rows_in']:,}", s["reject_rate_pct"],
        s["bad_duration"], s["bad_distance"], s["bad_fare"], s["bad_date"],
    )

    g = gold.build_gold(spark, s["affected_months"])
    log.info("gold    %s: %s", month, g["mart_rows"])

    summary = {"month": month, "bronze_rows": bronze_rows, "silver": s, "gold": g,
               "seconds": round(time.time() - t0, 1)}
    return summary


def run(months: list[str] | None = None, skip_ingest: bool = False) -> list[dict]:
    _setup_logging()
    months = months or config.DEFAULT_MONTHS
    config.ensure_dirs()

    if not skip_ingest:
        log.info("ingest: landing %s via dlt", months)
        info = run_ingestion(months)
        log.info("ingest: done (load_id=%s)", info["load_id"])

    spark = get_spark()
    try:
        summaries = [run_batch(spark, m) for m in months]

        log.info("running data-quality contracts")
        for r in quality.check_silver(spark) + quality.check_gold(spark):
            (log.info if r.passed else log.error)(str(r))
    finally:
        spark.stop()

    con = duckdb_serve.connect()
    log.info("serving: registered %s", duckdb_serve.register_gold(con))
    con.close()

    return summaries


def main() -> None:
    p = argparse.ArgumentParser(description="NYC TLC medallion lakehouse pipeline")
    p.add_argument("--months", nargs="*", help="months as YYYY-MM (default: config.DEFAULT_MONTHS)")
    p.add_argument("--skip-ingest", action="store_true", help="reuse already-landed raw files")
    args = p.parse_args()
    run(months=args.months, skip_ingest=args.skip_ingest)


if __name__ == "__main__":
    main()
