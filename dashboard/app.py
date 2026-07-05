"""Streamlit dashboard over the gold marts.

Reads the gold Delta tables directly with DuckDB's `delta_scan` (honouring the Delta
transaction log, so overwritten partitions aren't double-counted). No separate database
server and no warehouse write — the dashboard is a pure reader, which keeps it safe to run
while a pipeline build is in progress.

Run:  make dashboard      (or)      streamlit run dashboard/app.py
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

from nyc_lakehouse import config

st.set_page_config(page_title="NYC TLC Lakehouse", page_icon="🚕", layout="wide")

_MARTS = {
    "daily": config.GOLD_DIR / "gold_daily_zone_metrics",
    "hourly": config.GOLD_DIR / "gold_hourly_demand",
    "payment": config.GOLD_DIR / "gold_payment_mix",
}


@st.cache_resource
def _con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("INSTALL delta; LOAD delta;")
    return con


def _built(mart: str) -> bool:
    return (Path(_MARTS[mart]) / "_delta_log").exists()


@st.cache_data(ttl=60)
def _q(mart: str, sql: str):
    """Run a query against a gold mart, injecting its delta path as {t}."""
    path = Path(_MARTS[mart]).resolve().as_posix()
    return _con().execute(sql.format(t=f"delta_scan('{path}')")).df()


st.title("🚕 NYC TLC Medallion Lakehouse")
st.caption("Gold marts built by PySpark over Delta Lake, served through DuckDB.")

if not _built("daily"):
    st.warning(
        "No gold tables found yet. Build them first:\n\n"
        "```\nmake build-sample   # fast (250k rows/month)\n# or\nmake build          # full volume\n```"
    )
    st.stop()

# --- month filter ------------------------------------------------------------
months = _q("daily", "SELECT DISTINCT pickup_month FROM {t} ORDER BY 1")["pickup_month"].tolist()
# Keep the real calendar months; drop stray single-row far-past partitions from the picker.
real_months = [m for m in months if m >= "2024-01"] or months
picked = st.sidebar.multiselect("Pickup month", real_months, default=real_months)
month_filter = "', '".join(picked)
where = f"WHERE pickup_month IN ('{month_filter}')" if picked else ""

# --- KPIs --------------------------------------------------------------------
kpi = _q("daily", f"SELECT SUM(trips) trips, SUM(total_revenue) rev, "
                  f"SUM(total_revenue)/NULLIF(SUM(trips),0) rev_per_trip FROM {{t}} {where}").iloc[0]
c1, c2, c3 = st.columns(3)
c1.metric("Trips", f"{int(kpi['trips'] or 0):,}")
c2.metric("Revenue", f"${kpi['rev'] or 0:,.0f}")
c3.metric("Revenue / trip", f"${kpi['rev_per_trip'] or 0:,.2f}")

st.divider()
left, right = st.columns(2)

# --- top zones by revenue ----------------------------------------------------
with left:
    st.subheader("Top pickup zones by revenue")
    top = _q("daily", f"""
        SELECT pu_zone AS zone, pu_borough AS borough,
               SUM(trips) AS trips, SUM(total_revenue) AS revenue
        FROM {{t}} {where}
        GROUP BY 1, 2 ORDER BY revenue DESC LIMIT 12
    """)
    fig = px.bar(top, x="revenue", y="zone", color="borough", orientation="h",
                 labels={"revenue": "Revenue ($)", "zone": ""})
    fig.update_layout(yaxis={"categoryorder": "total ascending"}, height=440,
                      margin=dict(l=0, r=0, t=10, b=0))
    st.plotly_chart(fig, use_container_width=True)

# --- payment mix -------------------------------------------------------------
with right:
    st.subheader("Payment mix")
    if _built("payment"):
        pay = _q("payment", f"""
            SELECT payment_type_label AS method, SUM(trips) AS trips
            FROM {{t}} {where} GROUP BY 1 ORDER BY trips DESC
        """)
        fig = px.pie(pay, names="method", values="trips", hole=0.45)
        fig.update_layout(height=440, margin=dict(l=0, r=0, t=10, b=0))
        st.plotly_chart(fig, use_container_width=True)

# --- hourly demand curve -----------------------------------------------------
st.subheader("Demand curve by hour of day")
if _built("hourly"):
    demand = _q("hourly", f"""
        SELECT pickup_hour AS hour, SUM(trips) AS trips
        FROM {{t}} {where} GROUP BY 1 ORDER BY 1
    """)
    fig = px.area(demand, x="hour", y="trips", labels={"hour": "Hour of day", "trips": "Trips"})
    fig.update_layout(height=360, margin=dict(l=0, r=0, t=10, b=0))
    st.plotly_chart(fig, use_container_width=True)

st.caption("Data: NYC Taxi & Limousine Commission public trip records.")
