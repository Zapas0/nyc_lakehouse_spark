# NYC TLC Medallion Lakehouse

A **PySpark lakehouse** over New York City taxi trip data. dlt lands the raw Parquet;
PySpark refines it through **bronze → silver → gold** Delta Lake tables with partitioning
and incremental merge; DuckDB serves the gold marts to a Streamlit dashboard. Runs entirely
on a laptop or a free CI runner — no cluster, no cloud account, no API key.

> Project #2 of a 10-project data-engineering portfolio. The signal here is big-data
> patterns and lakehouse design: the medallion architecture, PySpark depth, Delta Lake
> semantics (MERGE, `replaceWhere`, partition-scoped overwrites), and idempotent incremental
> loading — the Databricks/Delta line on a CV, demonstrated on a real multi-million-row dataset.

## Architecture

```
                     ┌───────────────────────────── data/lakehouse ─────────────────────────────┐
   NYC TLC           │                                                                            │
   public   ─dlt──▶  │   RAW ──Spark──▶  BRONZE ──Spark──▶  SILVER ──Spark──▶  GOLD              │
   Parquet           │  (files)          (Delta)            (Delta)           (Delta ×3 marts)    │
      │              │                immutable landing   cleaned + merged   analytics marts      │
      │              │                                                             │              │
      └─dlt──▶ warehouse.duckdb  ◀── dim_taxi_zone + ingestion_manifest            │              │
                     │                                                             │              │
                     └─────────────────────────────────────────────────────────┼──┘
                                                                                 │
                                     DuckDB (delta_scan views) ──▶ Streamlit dashboard
```

- **dlt** owns *landing and bookkeeping*: it downloads each month's file only if it isn't
  already landed, writes an `ingestion_manifest` audit table, and loads the zone dimension.
- **PySpark** owns the *lakehouse transforms*: the three Delta layers.
- **DuckDB** owns *serving*: fast SQL over the gold Delta tables, zero infrastructure.

See [`docs/architecture.md`](docs/architecture.md) for the full design and per-layer contracts.

## The medallion layers

| Layer  | What it holds | Key move |
|--------|---------------|----------|
| **bronze** | A faithful copy of what arrived, plus ingestion metadata. No cleaning. | `replaceWhere` per `_batch_month` → re-landing a month is a clean partition swap. |
| **silver** | Cleaned, conformed, deduplicated, analytics-grade trips. | Validate against documented thresholds, count every rejection by reason, then Delta **MERGE** on a deterministic `trip_key`. |
| **gold** | Aggregated marts answering specific questions. | Recompute only the touched `pickup_month` partitions (`replaceWhere` + dynamic overwrite). |

Each layer is independently **idempotent** — re-running a batch never duplicates rows.

## How a run works

The unit of work is one **month** ("batch"). For each month the pipeline runs:

```
ingest (dlt) ─▶ bronze ─▶ silver ─▶ gold ─▶ quality contracts ─▶ register serving views
```

Every stage logs a compact structured line, so a run reads like an audit trail:

```
ingest: landing ['2024-01', '2024-02'] via dlt
bronze  2024-01: 250,000 rows landed                 # sample mode; a full run lands ~2,964,624
silver  2024-01: 242,939 kept (2.82% rejected) | bad_dur=… bad_dist=… bad_fare=… bad_date=…
gold    2024-01: {'gold_daily_zone_metrics': 1004, 'gold_hourly_demand': 168, 'gold_payment_mix': 6}
[PASS] silver_trip_key_unique: 242939 distinct keys of 242939 rows
[PASS] gold_payment_mix_sums_100: 0 months off by >0.5pp
```

## Data model

```
ingestion_manifest (audit)     dim_taxi_zone (dimension)       silver_trips (fact)
  month  PK                       location_id  PK                trip_key  PK  (surrogate)
  source_url, local_path          borough                        pickup_ts, dropoff_ts
  size_bytes, row_count           zone                           pickup_month (partition)
  sha256, landed_at               service_zone                   PU/DOLocationID, distance,
                                                                 duration, fare, tip_pct,
gold_daily_zone_metrics   gold_hourly_demand   gold_payment_mix  total_amount, payment label
  month(part), date         month(part), hour    month(part)
  borough, zone             borough              payment method
  trips, revenue,           trips, avg_fare      trips, revenue,
  avg_fare, avg_tip_pct                          pct_of_trips
```

Gold joins silver to the zone dimension on `PULocationID = location_id`; unmatched locations
fall back to `Unknown` rather than being dropped.

## Quickstart

```bash
make setup            # install runtime + dev dependencies (needs Python 3.11+ and a JVM 17/21)

make build-sample     # fast end-to-end run: 250k rows/month  (recommended first run)
# or
make build            # full volume: the complete ~3M rows/month

make serve            # print the headline analytics queries
make dashboard        # launch the Streamlit dashboard at http://localhost:8501
make test             # run the unit suite
make lint             # ruff
```

Process a single batch and reuse already-landed files:

```bash
python -m nyc_lakehouse.pipeline --months 2024-01 --skip-ingest
```

### Docker

```bash
docker compose up                      # builds the lakehouse (sample mode) into ./data
docker compose --profile serve up      # also serves the dashboard on :8501
```

The container carries its own JVM, so Docker is the zero-setup path. Set `NYC_SAMPLE_ROWS=`
(empty) in `docker-compose.yml` to process the full volume.

## Results

From a run over **January + February 2024** (full figures in
[`docs/sample_results.md`](docs/sample_results.md)):

- **Ingested (full scale):** 2,964,624 + 3,007,526 raw trips across the two months; 265 zones.
- **Top pickup zones by revenue:** JFK Airport (**$2.21M**), LaGuardia (**$1.05M**), then
  Midtown Center, Times Sq, Upper East Side, Penn Station, Midtown East — the airports lead
  on revenue despite fewer trips, because long airport runs carry high fares.
- **Payment mix (Jan 2024):** credit card **78.1%**, cash **20.5%**, dispute 0.9%, no-charge 0.5%.

The analytics tables above are from a representative sample run (250k rows/month) for fast
reproduction; a full `make build` produces the same shape at full magnitude.

## Incremental loading & idempotency

Every stage is designed so an interrupted or repeated run converges to the same state:

| Stage  | Mechanism | Effect |
|--------|-----------|--------|
| ingest | dlt resource state + `merge` on `month` | Landed months aren't re-downloaded; one manifest row per month. |
| bronze | `replaceWhere` on `_batch_month` | Re-landing overwrites just that batch. |
| silver | Delta `MERGE` on `trip_key AND pickup_month` | Row-level upsert; safe under partial reruns. |
| gold   | partition-scoped overwrite on `pickup_month` | Cheap refresh; a new month never forces a full recompute. |

## Design notes

The part worth probing — the trade-offs and why they were made.

**Why this stack.** The brief is "big-data lakehouse patterns," and the goal is to
demonstrate them without a bill. Delta Lake gives real ACID table semantics (MERGE, time
travel, `replaceWhere`) on plain files; PySpark is the transform engine those patterns are
written against; DuckDB is a genuinely fast serving engine that reads Delta directly. The
combination runs the *same code and semantics* you'd run on Databricks, on a laptop. The
honest trade-off: local Spark on a few million rows is slower per-row than DuckDB or Polars
would be — the point isn't raw speed, it's the distributed-engine patterns and lakehouse
table format, which are what transfer to a cluster.

**dlt lands, Spark transforms.** Ingestion and transformation are deliberately separated.
dlt is excellent at extract + load + state (incremental landing, retries, schema tracking,
an audit manifest) and weak as a heavy compute engine; Spark is the opposite. Pushing
cleaning into dlt or re-implementing file-landing in Spark would blur a boundary that keeps
each tool doing what it's good at. The raw zone stays as *files* (not a Delta table) so the
untouched source is always available to reprocess.

**`replaceWhere` vs `MERGE`.** Both give idempotency, but they answer different questions.
Bronze and gold are *derived and disposable per partition*, so overwriting a whole partition
(`replaceWhere`) is the simplest correct choice — no row matching needed. Silver is the
*trustworthy record*, where I want row-level upsert semantics (update a corrected trip,
insert a new one) without rewriting untouched history, which is exactly what `MERGE` on the
surrogate key provides. Using the heavier MERGE only where it earns its cost is the point.

**A deterministic surrogate key.** TLC trips have no primary key. Rather than trust
`(vendor, pickup_time)` to be unique, silver hashes the natural columns into
`trip_key = sha2(...)`. It's stable across runs (so MERGE and dedup are reproducible) and
content-addressed (an identical trip always collapses to one row). Trade-off: a hash won't
detect two genuinely-distinct trips that share every field — acceptable here, and the
`silver_trip_key_unique` contract makes the assumption explicit and checked.

**Quality is counted, not silent.** Implausible rows (sub-minute or >24h trips, >200-mile
distances, absurd fares, far-past dates) are rejected — but every rejection is tallied *by
reason* and logged, never dropped quietly. A silent filter that removes 3% of your data is a
bug you find in production; a counted one is an observable metric. The thresholds live in one
documented dataclass so reviewers can argue with the numbers.

**The watermark is the data, not the filename.** The `2024-01` file contains stray pickup
timestamps from years like 2009 — real artifacts of the source. Partitioning by a
month *derived from the actual timestamp* (not the filename) is what surfaces those as tiny
separate partitions instead of silently mislabeling them. It costs an extra shuffle; it buys
correctness.

**Failure handling.** Raw downloads stream to a `.part` file and are atomically renamed on
success, so a killed download never leaves a half-written Parquet. Delta commits are atomic
per operation, and every stage is idempotent, so an interrupted run is fixed by re-running
it. Post-build contracts (`transform/quality.py`) assert the invariants a broken transform
would violate — unique keys, no negative revenue, payment shares summing to ~100% — and are
logged on every run.

**Sample mode.** `NYC_SAMPLE_ROWS` caps rows per file so the whole pipeline — including CI —
runs in well under a minute, while the identical code path processes the full ~3M rows/month
when it's unset. Fast feedback locally and in CI, full fidelity on demand.

**Portability without edits.** Every environment-specific value (`NYC_DATA_ROOT`,
`NYC_SAMPLE_ROWS`, `NYC_SPARK_MEMORY`, shuffle partitions) is an env var with a sane default,
so the same code runs on a laptop, in the Docker image, and on a CI runner unchanged. The one
non-obvious requirement — Spark 3.5 needs `--add-opens` JVM flags on Java 17+ — is handled in
code (`spark_session.py`), not left as a README footnote for the next person to rediscover.

**What I'd change to scale.** On a real cluster: register the tables in a catalog (Unity /
Glue) instead of paths; run `OPTIMIZE` + Z-ordering on the merge keys to keep file sizes
healthy; and if the source became a stream, swap the file-landing step for Structured
Streaming / Auto Loader while keeping bronze/silver/gold intact. Orchestration would move to
Dagster (that's portfolio **project #9**), and the serving layer could be exposed as a REST
API (**project #8**) rather than only a dashboard.

## Project layout

```
nyc-lakehouse/
├── src/nyc_lakehouse/
│   ├── config.py               # paths, batch months, cleaning thresholds, column lists
│   ├── ingestion/
│   │   └── landing.py          # dlt: download raw, manifest audit table, zone dimension
│   ├── transform/
│   │   ├── spark_session.py    # Delta-enabled SparkSession (Java 17+ module opens)
│   │   ├── bronze.py           # raw Parquet → Delta, replaceWhere per batch
│   │   ├── silver.py           # clean/derive/validate/dedupe + MERGE (pure fns)
│   │   ├── gold.py             # 3 marts, partition-scoped overwrite (pure fns)
│   │   └── quality.py          # post-build data-quality contracts
│   ├── serving/
│   │   └── duckdb_serve.py     # DuckDB views over gold via delta_scan
│   └── pipeline.py             # orchestrator + CLI
├── dashboard/app.py            # Streamlit over the gold marts
├── tests/                      # unit tests for the pure transforms (fast, in-memory)
├── docs/
│   ├── architecture.md         # full design + layer contracts
│   └── sample_results.md       # real captured output
├── seeds/taxi_zone_lookup.csv  # taxi-zone dimension (265 zones)
├── Dockerfile / docker-compose.yml
├── Makefile
└── .github/workflows/ci.yml    # ruff + pytest on every push
```

## Tech

Python 3.11+ · dlt 1.28 · PySpark 3.5 · delta-spark 3.2 · DuckDB · Streamlit · Java 17/21.

Data: [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
public trip records (free, no key).
