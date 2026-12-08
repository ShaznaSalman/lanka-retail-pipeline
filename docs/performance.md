# Performance

Measured on a Windows 11 laptop (Python 3.11, DuckDB 2.0.1, dbt-core 1.12.8), on the full history:
2025-01-01 to 2026-12-09, **708 business days, 6,913 store files, 2.46 million sales lines**.

## The nightly run

One business day on top of the full history (`lanka-pipeline run --date 2026-12-09`), from `ops.pipeline_runs`:

| Task | Seconds | Rows |
|---|---:|---|
| `extract_apis` | 12.99 | 81 rows upserted (3 FX days checked, 7 days × 10 cities of weather) |
| `simulate_store_exports` | 0.48 | 4,376 lines written to the landing zone |
| `ingest_files` | 1.14 | 4,376 read, 4,368 loaded, 8 quarantined |
| `validate` | 0.08 | 10 dataset checks |
| `dbt_build` | 21.41 | 16 models, 5 seeds, 58 tests (dbt's own time 9.5 s; the rest is dbt starting up) |
| `post_load_checks` | 0.03 | 2 checks |
| `forecast_revenue` | 0.65 | 280 forecast rows + backtest |
| **Total** | **36.8** | |

Most of the time goes to waiting on the public APIs and to starting dbt. The data work itself takes a few seconds.

## Incremental models

`stg_sales_lines` and `fct_sales_lines` are incremental (`delete+insert` by date, rebuilding the last 3 days).
`dbt run` timings from `run_results.json`, best of two runs:

| Model | Full refresh (2.46 M rows) | Incremental (last 3 days) | Speed-up |
|---|---:|---:|---:|
| `stg_sales_lines` | 3.12 s | 0.62 s | 5.0× |
| `fct_sales_lines` | 1.79 s | 0.41 s | 4.4× |
| All 16 models | 8.90 s | 5.23 s | 1.7× |

The full-refresh time grows with history. The incremental time stays flat, so the gap widens every day: after
five years of data, the two big models would take over 10 seconds to rebuild in full, but still under a second
incrementally. The 3-day look-back costs little and picks up late files and re-sends without a manual backfill.

## Validation in SQL, not in Python loops

Each contract rule is a SQL expression. DuckDB evaluates all of them at once, vectorised, over the whole file:

| Benchmark | Result |
|---|---|
| 14 row rules (including two subqueries against the catalogue) over all 2,452,955 bronze rows | **0.71 s, about 3.5 million rows per second** |
| One day's ingestion (11 files, about 4,400 rows): hash, header check, rules, Parquet write, transactional insert | about 1.1 s, mostly fixed cost per file |

## Storage

| | Size |
|---|---:|
| Sales files as CSV (estimated from 7 days kept in landing: 76 bytes per row) | ≈ 188 MB |
| The same rows in the Parquet lake (zstd), **plus** six lineage and quality columns | 66 MB (35 %) |
| DuckDB warehouse: bronze, silver, gold, ml and ops | 403 MB |

Raw landing files are deleted after 7 days (`LANDING_RETENTION_DAYS`); the Parquet lake keeps everything.

## What makes it fast

* **Columnar storage and vectorised execution** (DuckDB, Parquet): aggregations read only the columns they need.
* **Partitioning by business date** in the lake (`business_date=YYYY-MM-DD/`): reprocessing one day reads one folder.
* **Incremental models with a look-back** instead of rebuilding history every night.
* **Idempotent ingestion by file hash**: a re-run skips everything already loaded, so retries cost little.
* **Set-based validation**: rules are SQL, evaluated by the database engine, not row by row in Python.
* **Pushed-down filters**: `int_sales_enriched` is a view, so the incremental filter in `fct_sales_lines` reaches
  the joins and only the last few days are joined to rates, weather and products.
* **Bulk API extraction during backfills**: weather in 92-day requests per city instead of one request per day;
  the daily run only asks for the last week.
* **One dbt build per backfill**, not one per day.

## Where it would need to change at scale

At about 100 times this volume (1,000 stores), the single-file warehouse and a single Airflow worker become the
limits. The next steps would be: a server warehouse (see [deployment](deployment.md#moving-to-a-cloud-warehouse)),
ingesting store files in parallel (Airflow dynamic task mapping over the files of a drop), and clustering or
partitioning `fct_sales_lines` by `sale_date` in the warehouse.

## Machine learning and serving

| Step | Time on the full history |
|---|---:|
| `train_model`: build 24,704 training rows (SQL), 13-block rolling backtest, permutation importance, final fit | about 30 s, once a week |
| `forecast_revenue`: baseline plus model forecasts for 10 stores × 28 days | about 1 s |
| `publish_serving`: 18 tables, 16,219 rows, swapped in atomically | about 1 s; the file is 5.5 MB |
| API request (open the snapshot, query, serialise) | a few milliseconds |

The training rows are built in one SQL query over weekly origins rather than a Python loop, which takes 0.2 s.
