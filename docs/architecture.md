# Architecture

## Overview

A local **lakehouse** built on the medallion pattern. Raw taxi data is landed once by
dlt, then progressively refined by PySpark through three Delta Lake layers, and finally
served for analytics by DuckDB. Every layer is a Delta table on the local filesystem;
Spark is the transform engine and DuckDB is the query engine.

```
                    ┌──────────────────────────────────────────────────────────────┐
                    │                         data / lakehouse                       │
  NYC TLC           │                                                                │
  public   ─dlt──▶  │  RAW ──Spark──▶ BRONZE ──Spark──▶ SILVER ──Spark──▶ GOLD ────┐ │
  Parquet           │  (files)        (Delta)           (Delta)          (Delta)   │ │
     │              │                                                              │ │
     │  dlt also loads:                                                            │ │
     └──▶ warehouse.duckdb: dim_taxi_zone + ingestion_manifest                     │ │
                    │                                                              │ │
                    └──────────────────────────────────────────────────────────┼─┘
                                                                                 │
                                            DuckDB delta_scan (views) ◀──────────┘
                                                     │
                                                     ▼
                                            Streamlit dashboard
```

## The four zones

| Zone   | Format            | Written by | Contract |
|--------|-------------------|------------|----------|
| raw    | Parquet files     | dlt        | Byte-for-byte copy of the source; nothing altered. |
| bronze | Delta (`_batch_month`) | Spark | Faithful record of *what arrived* + ingestion metadata. No cleaning. |
| silver | Delta (`pickup_month`) | Spark | Cleaned, conformed, deduplicated, analytics-grade trips. |
| gold   | Delta (`pickup_month`) | Spark | Aggregated marts answering specific analytical questions. |

The **raw** zone stays as files (not a table) because Spark reads Parquet directly and we
want the untouched source available for reprocessing. The dimension and the audit manifest
are small, so dlt loads them straight into DuckDB rather than the lake.

## Layer contracts

### Bronze — *immutable landing*
- Adds only `_batch_month`, `_source_file`, `_ingested_at`.
- Partitioned by `_batch_month`; written with `replaceWhere = "_batch_month = '<m>'"`, so a
  re-run of a month overwrites exactly that partition and nothing else.
- `mergeSchema` is on to tolerate month-to-month column drift (TLC occasionally adds fields).

### Silver — *trustworthy trips*
- Casts timestamps and derives `trip_duration_min`, `avg_speed_mph`, `tip_pct`, calendar
  parts (`pickup_date`, `pickup_month`, `pickup_hour`), and a human `payment_type_label`.
- Rejects implausible rows against documented thresholds (see `config.QualityThresholds`)
  and **counts every rejection by reason** — data quality is observable, not silent.
- Builds a deterministic `trip_key = sha2(concat_ws(...))` over the natural columns (the
  source has no primary key), then deduplicates on it.
- Upserts into the silver table with a Delta **MERGE** on `trip_key AND pickup_month`, so
  reprocessing a batch is idempotent (matched rows update, new rows insert).

### Gold — *analytics marts*
Three marts, each on a calendar grain so rebuilds are partition-scoped:
- `gold_daily_zone_metrics` — trips, revenue, and quality by pickup date × pickup zone.
- `gold_hourly_demand` — trips and average fare by hour-of-day × borough.
- `gold_payment_mix` — payment-method share of trips and revenue by month.

Each mart is recomputed **only for the months a batch touched** (reported by silver) and
written with `replaceWhere pickup_month IN (...)` + dynamic partition overwrite, so a new
month never triggers a full-history recompute.

## Incremental & idempotency strategy

| Layer  | Mechanism | Why |
|--------|-----------|-----|
| ingest | dlt resource state (`landed_months`) + `merge` on `month` | Skip re-downloading; one manifest row per month. |
| bronze | `replaceWhere` on `_batch_month` | Re-landing a month is a clean partition swap. |
| silver | Delta `MERGE` on `trip_key` | Row-level upsert; safe against partial reruns. |
| gold   | partition-scoped overwrite on `pickup_month` | Cheap incremental refresh; no full recompute. |

The unit of work is **one month ("batch")**. The pipeline processes months sequentially and
each stage is independently idempotent, so an interrupted run can simply be re-run.

## Serving

DuckDB opens `warehouse.duckdb` (where dlt already put the dimension and manifest), loads
the `delta` extension, and exposes each gold mart as a view via `delta_scan(<path>)`. Views
read the Delta transaction log, so partitions overwritten by an incremental run are never
double-counted. The dashboard and any ad-hoc SQL then hit a single database.

## Data model

```
ingestion_manifest (audit)        dim_taxi_zone (dimension)
  month           PK                location_id  PK
  source_url                        borough
  local_path                        zone
  size_bytes                        service_zone
  row_count
  sha256                          silver_trips (fact, cleaned)
  landed_at                         trip_key     PK (surrogate)
                                    pickup_ts, dropoff_ts
gold_daily_zone_metrics             pickup_month (partition)
  pickup_month (partition)          PULocationID / DOLocationID
  pickup_date                       trip_distance, trip_duration_min
  pu_borough, pu_zone               fare_amount, tip_pct, total_amount
  trips, total_revenue              payment_type_label
  avg_fare, avg_tip_pct, ...        ...
```

Gold joins silver to `dim_taxi_zone` on `PULocationID = location_id`; unmatched pickup
locations fall back to `Unknown` rather than being dropped.

## Failure handling

- **Atomic downloads.** Raw files stream to a `.part` temp file and are renamed on success,
  so a crashed download never leaves a half-written Parquet for Spark to choke on.
- **Interrupted runs.** Delta commits are atomic per operation; a killed run leaves the last
  committed table version intact, and every stage is idempotent, so re-running fixes state.
- **Post-build contracts.** `transform/quality.py` asserts invariants on the built tables
  (unique `trip_key`, no non-positive durations, no negative revenue, payment shares sum to
  ~100%). The pipeline logs each check; a broken transform is caught before the dashboard.
- **Schema drift.** `mergeSchema` on bronze/gold writes absorbs added columns instead of
  failing the run.
