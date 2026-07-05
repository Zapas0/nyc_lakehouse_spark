"""Serving layer (DuckDB).

DuckDB is the fast, zero-infra query engine over the gold marts. It reads the Delta tables
directly via `delta_scan` (honouring the transaction log, so overwritten partitions aren't
double-counted) and exposes them as views in the same `warehouse.duckdb` file that dlt
loaded the dimension and ingestion manifest into. The dashboard and any ad-hoc analysis
then hit a single database with everything registered.
"""
from __future__ import annotations

from pathlib import Path

import duckdb

from nyc_lakehouse import config

GOLD_MARTS = ["gold_daily_zone_metrics", "gold_hourly_demand", "gold_payment_mix"]


def connect(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """Open the warehouse DB with the Delta extension loaded."""
    con = duckdb.connect(str(config.WAREHOUSE_DB), read_only=read_only)
    con.execute("INSTALL delta; LOAD delta;")
    return con


def register_gold(con: duckdb.DuckDBPyConnection) -> list[str]:
    """(Re)create a view over each gold mart's Delta table. Returns the views created."""
    con.execute("CREATE SCHEMA IF NOT EXISTS gold;")
    created = []
    for mart in GOLD_MARTS:
        path = (config.GOLD_DIR / mart).resolve()
        if not (Path(path) / "_delta_log").exists():
            continue  # mart not built yet
        con.execute(
            f"CREATE OR REPLACE VIEW gold.{mart} AS "
            f"SELECT * FROM delta_scan('{path.as_posix()}');"
        )
        created.append(f"gold.{mart}")
    return created


def example_queries(con: duckdb.DuckDBPyConnection) -> dict[str, list]:
    """A few headline analytics queries used by the dashboard and the README."""
    out: dict[str, list] = {}

    out["top_zones_by_revenue"] = con.execute(
        """
        SELECT pu_borough, pu_zone,
               SUM(trips)                AS trips,
               ROUND(SUM(total_revenue)) AS revenue
        FROM gold.gold_daily_zone_metrics
        GROUP BY 1, 2
        ORDER BY revenue DESC
        LIMIT 10
        """
    ).fetchall()

    out["demand_by_hour"] = con.execute(
        """
        SELECT pickup_hour, SUM(trips) AS trips
        FROM gold.gold_hourly_demand
        GROUP BY 1
        ORDER BY 1
        """
    ).fetchall()

    out["payment_mix"] = con.execute(
        """
        SELECT pickup_month, payment_type_label, SUM(trips) AS trips
        FROM gold.gold_payment_mix
        GROUP BY 1, 2
        ORDER BY 1, trips DESC
        """
    ).fetchall()

    return out


if __name__ == "__main__":
    con = connect()
    print("registered:", register_gold(con))
    for name, rows in example_queries(con).items():
        print(f"\n=== {name} ===")
        for r in rows[:12]:
            print(" ", r)
