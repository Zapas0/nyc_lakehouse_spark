# Sample results

Real output from a run over **January + February 2024** yellow-taxi data. Ingestion figures
are full-scale (the whole file is downloaded); the analytics below are from a representative
**sample run** (`NYC_SAMPLE_ROWS=250000`, i.e. 250k rows/month) so the numbers reproduce
quickly. A full `make build` processes the complete ~3M rows/month and reports the same
shape at larger magnitudes.

## Ingestion (full scale — from `ingestion_manifest`)

| month   | rows landed | size      | sha256 (prefix) |
|---------|------------:|----------:|-----------------|
| 2024-01 |   2,964,624 | 49.96 MB  | `c4d59da7bbc8…` |
| 2024-02 |   3,007,526 | 50.35 MB  | `c76c43c18c6c…` |

`dim_taxi_zone`: **265** zones loaded.

## Cleaning (silver, sample run)

Rows kept per pickup month after validation + dedupe (out of 250k sampled per file,
≈ 2–3% rejected as implausible):

| pickup_month | trips   | revenue      |
|--------------|--------:|-------------:|
| 2024-01      | 242,938 | $7,301,379   |
| 2024-02      | 244,512 | $6,494,698   |
| 2023-12      |      10 | $225         |
| 2009-01      |       1 | $9           |

The tiny `2023-12` and `2009-01` partitions are **not a bug** — they are stray far-past
pickup timestamps that genuinely exist in the TLC source files. The pipeline keeps them
(they pass the plausibility rules) and partitions by the real timestamp, which is exactly
why `pickup_month` is derived from the data rather than the filename.

## Gold marts

| mart                     | rows  | grain                            |
|--------------------------|------:|----------------------------------|
| gold_daily_zone_metrics  | 1,493 | pickup date × pickup zone        |
| gold_hourly_demand       |   296 | hour-of-day × borough            |
| gold_payment_mix         |    11 | payment method × month           |

### Top pickup zones by revenue

| borough   | zone                          | trips  | revenue     |
|-----------|-------------------------------|-------:|------------:|
| Queens    | JFK Airport                   | 27,092 | $2,214,774  |
| Queens    | LaGuardia Airport             | 16,038 | $1,045,707  |
| Manhattan | Midtown Center                | 23,490 | $590,487    |
| Manhattan | Times Sq/Theatre District     | 16,415 | $473,162    |
| Manhattan | Upper East Side South         | 22,469 | $444,439    |
| Manhattan | Penn Station/Madison Sq West  | 18,447 | $443,994    |
| Manhattan | Upper East Side North         | 21,625 | $440,977    |
| Manhattan | Midtown East                  | 17,927 | $427,200    |

The two airports dominate revenue despite lower trip counts than Midtown — long airport
runs carry high fares. That single insight is the medallion payoff: raw meter records become
a ranked, business-readable table.

### Payment mix (2024-01)

| method       | trips   | share |
|--------------|--------:|------:|
| credit_card  | 189,781 | 78.1% |
| cash         |  49,804 | 20.5% |
| dispute      |   2,269 |  0.9% |
| no_charge    |   1,084 |  0.5% |

Regenerate any of this with `make serve` (prints the headline queries) or explore it
interactively with `make dashboard`.
