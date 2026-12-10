# Lanka Retail data pipeline

[![CI](https://github.com/ShaznaSalman/lanka-retail-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/ShaznaSalman/lanka-retail-pipeline/actions/workflows/ci.yml)
[![Airflow end-to-end](https://github.com/ShaznaSalman/lanka-retail-pipeline/actions/workflows/e2e-airflow.yml/badge.svg)](https://github.com/ShaznaSalman/lanka-retail-pipeline/actions/workflows/e2e-airflow.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12-blue)
![dbt](https://img.shields.io/badge/dbt-1.12-orange)
![Airflow](https://img.shields.io/badge/airflow-3.4-017CEE)
![DuckDB](https://img.shields.io/badge/duckdb-2.0-yellow)
![scikit-learn](https://img.shields.io/badge/scikit--learn-1.9-F7931E)
![FastAPI](https://img.shields.io/badge/FastAPI-0.162-009688)
![Streamlit](https://img.shields.io/badge/Streamlit-1.68-FF4B4B)

**[Open the live dashboard](https://lanka-retail-pipeline-bwmfkegbikxv5oyp2pmsps.streamlit.app/)**: runs on the demo snapshot, so no setup is needed. If it has been asleep, it takes about 30 seconds to wake up.

A production-style data platform for a fictional chain of ten supermarkets in Sri Lanka. Every night it
**extracts** store sales files and two public APIs, **validates** them against data contracts, **loads** them
into a DuckDB warehouse in Bronze, Silver and Gold layers, **transforms** them with dbt, **forecasts** revenue
with a machine-learning model that must beat a baseline before it is used, and **serves** the results through a
REST API and a dashboard. It **monitors** failures, freshness, run times and data quality throughout. Airflow
schedules it, Docker packages it, and GitHub Actions tests all of it on every push.

![The dashboard's store explorer: 90 days of revenue and the model's 28-day forecast with its 80 % interval](docs/images/dashboard-store.png)

> **About the data.** The store sales and loyalty members are **simulated**: no real company's data is used.
> The simulation is deliberately messy (duplicates, bad prices, schema changes, late and broken files) so the
> pipeline has real problems to catch. The **exchange rates and weather are real**, from public APIs.

## What it shows

| Area | In this project |
|---|---|
| Extraction | Daily CSV drops from 10 stores and a CRM; REST APIs ([currency-api](https://github.com/fawazahmed0/exchange-api), [Open-Meteo](https://open-meteo.com/)) with retries, back-off and a fallback mirror |
| Validation | YAML [data contracts](pipeline/contracts/sales_lines.yml) per source: schema checks with known aliases, 14 row rules as SQL, quarantine table, whole-file rejection |
| Loading | Idempotent ingestion keyed on SHA-256, Parquet lake partitioned by business date, transactional loads |
| Warehouse | DuckDB, **Bronze → Silver → Gold**, star schema plus marts, incremental models with a late-data look-back |
| Transformation | dbt: 16 models, 5 seeds, 58 tests, documented columns, lineage graph |
| Orchestration | Airflow 3 DAG, 9 tasks, retries, failure callback, daily at 02:00 Asia/Colombo |
| Data quality | Missing values, duplicates, schema drift, inconsistent and out-of-range values, referential integrity, completeness, volume anomalies, reconciliation: [docs](docs/data-quality.md) |
| Observability | Every task's duration, rows and errors in `ops.pipeline_runs`; every check in `ops.dq_results`; alerts to `ops.alerts` and Slack; `lanka-pipeline status` |
| Governance | Row-, file- and model-level lineage; PII hashed at ingestion; retention; role model: [docs](docs/governance.md) |
| Performance | Columnar storage, incremental models, set-based validation: [measurements](docs/performance.md) |
| Machine learning | Gradient-boosted revenue forecast (scikit-learn), leakage-free features, 13-fold rolling backtest against a baseline, promotion rule, calibrated 80 % intervals, model registry: [docs](docs/ml.md) |
| API | FastAPI, 14 read-only endpoints, typed responses, OpenAPI docs, optional API key: [docs](docs/api.md) |
| Dashboard | Streamlit, 7 pages for store managers, analysts and the data team: [docs](docs/dashboard.md) |
| Engineering | 42 tests (unit, end-to-end, API, every dashboard page), Ruff, Docker, CI/CD, runbook |

## Architecture

```mermaid
flowchart LR
    POS["10 store POS exports<br/>(CSV, simulated)"] --> LZ[Landing zone]
    CRM["Loyalty CRM<br/>(CSV, simulated)"] --> LZ
    LZ -->|"contract check, row rules,<br/>PII hashing, SHA-256 manifest"| BR[(Bronze)]
    LZ --> PQ[[Parquet lake]]
    FX["FX rates API"] -->|retries + fallback| BR
    WX["Open-Meteo weather API"] --> BR
    BR -->|dbt| SV[(Silver)] -->|dbt| GD[(Gold)]
    GD --> MART["Marts: daily KPIs, P&L,<br/>RFM, weather impact"]
    GD --> ML["Forecast model<br/>(trained weekly, promoted<br/>only if it beats the baseline)"]
    MART & ML --> SRV[("Serving snapshot<br/>(read-only, aggregates)")]
    SRV --> API["REST API<br/>(FastAPI)"]
    SRV --> DASH["Dashboard<br/>(Streamlit)"]
    BR & SV & GD -.-> DQ{{"Data-quality checks<br/>+ dbt tests"}} -.-> OPS["ops.* tables<br/>+ alerts"]
```

```mermaid
flowchart LR
    A[extract_apis] --> B[simulate_store_exports] --> C[ingest_files] --> D[validate] --> E[dbt_build]
    E --> F[post_load_checks] --> G[train_model] --> H[forecast_revenue] --> I[publish_serving]
```

More diagrams and the design decisions: [docs/architecture.md](docs/architecture.md).

## Quick start

Needs Python 3.11 or later. No accounts, keys or cloud services.

```bash
git clone https://github.com/ShaznaSalman/lanka-retail-pipeline.git
cd lanka-retail-pipeline
python -m venv .venv && source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements/dev.txt && pip install --no-deps -e .

# a month of data, offline, from recorded API responses (about a minute)
PIPELINE_OFFLINE=1 lanka-pipeline backfill --start 2025-01-01 --end 2025-01-31

lanka-pipeline status       # freshness, run times, failed checks, alerts
uvicorn api.main:app        # REST API: http://localhost:8000/docs
streamlit run dashboard/app.py   # dashboard: http://localhost:8501
pytest                      # the test suite
```

The dashboard also runs on its own, without the pipeline: it falls back to a snapshot of the full run bundled in
`dashboard/demo/`, which is how it is hosted on Streamlit Community Cloud.

With the live APIs instead: `lanka-pipeline backfill --start 2025-01-01` loads everything up to yesterday, and
`lanka-pipeline run` runs the nightly pipeline for yesterday.

With Docker: `cp .env.example .env && docker compose up --build` starts Airflow (<http://localhost:8080>), the API
(<http://localhost:8000/docs>) and the dashboard (<http://localhost:8501>).

Full instructions, configuration and how to move to a cloud warehouse: [docs/deployment.md](docs/deployment.md).

## Results from a full run

A backfill from 1 January 2025 to 9 December 2026 with the live APIs (`lanka-pipeline backfill --start 2025-01-01`):

| | |
|---|---|
| Business days | 708 |
| Files received | 6,913 store files, 708 loyalty exports |
| Sales lines | 2,457,814 received → 4,859 quarantined, 6,169 duplicates removed → **2,446,786 in gold** |
| Exchange rates and weather | 708 days of USD/LKR (293 → 345, real), 7,080 city-days of weather |
| dbt | 58 tests passed; gold reconciles with bronze line for line |
| Run time | 36.8 s for a nightly run on top of the full history ([details](docs/performance.md)) |

What the checks caught, as designed into the simulation:

| Problem in the data | Caught by | Outcome |
|---|---|---|
| Lines without a SKU, unknown SKUs, prices ×100, impossible timestamps, zero quantities | contract row rules | 4,859 rows quarantined, each with the rules it broke |
| Duplicate lines in store exports | silver de-duplication, `duplicate_rate` check | 6,169 removed |
| Store S07's new POS renamed `unit_price_lkr` (from 2026-03-01) | contract alias | 284 files loaded, each flagged as handled drift |
| Store S04's broken export on 2026-08-12 (`item_code` instead of `sku`) | schema contract | file rejected, critical alert; the re-send loaded next day |
| 74 files that arrived a day late | `stores_reported_today` (warning) | loaded with the next drop; the dbt look-back rebuilt the day |
| Store-days with unusual volume (mostly heavy rain, and December peaks) | `row_count_anomaly` | 22 warnings |
| Days without a published exchange rate | `int_fx_daily_filled` | last rate carried forward, with its age recorded |

And a few things the gold layer shows (from the simulated sales, so they describe the simulation, not real shoppers):

* **Rain and footfall**: on very heavy rain days (≈ 50 mm) store traffic is 29 % below normal for that store,
  weekday and month; on heavy rain days, 9 % below (`mart_weather_impact`, using the real weather).
* **Payments**: cash fell from 55 % of receipts in January 2025 to 40 % in December 2026, while LankaQR rose from
  10 % to 20 %.
* **Revenue in dollars**: comparing 1 January–9 December of both years, same-store revenue (the nine stores open in
  both) rose 7 % in rupees but fell 1 % in US dollars, because the rupee weakened from about 293 to 333 per dollar
  (real rates).

### The forecasting model

Gradient-boosted trees forecast each store's revenue 28 days ahead. They were scored against an 8-week weekday-average
baseline in a rolling backtest: 13 blocks over the last year, each trained only on earlier data.

| | Model | Baseline |
|---|---:|---:|
| Daily revenue error (MAPE) | **16.9 %** | 18.8 % |
| Weekly-total error (MAPE) | **10.2 %** | 13.1 % |
| 80 % interval: share of actuals inside, on unseen weeks | 85 % | |

The model was promoted because it is better daily and 22 % better on weekly totals (the rule asks for 10 %). It
wins most where seasonality matters: from March 2026, with a year of history, it anticipates the April New Year
peak that the baseline misses. In December 2025, with no previous December to learn from, it did worse: that block
is reported, not hidden. Details: [docs/ml.md](docs/ml.md).

## Repository layout

```
pipeline/                  Python package: the pipeline's steps
  extract_api.py           FX and weather extraction
  simulator.py             simulated store exports (the stand-in for real stores)
  ingest.py                landing → bronze: contracts, quarantine, Parquet, manifest
  contracts/*.yml          data contracts
  quality.py               dataset checks, reconciliation, dbt result capture
  observability.py         task tracking (ops.pipeline_runs)
  alerts.py                alerts (ops.alerts + Slack)
  forecast.py              baseline forecast + backtest
  ml.py                    forecasting model: features, rolling backtest, promotion, registry
  serving.py               read-only snapshot for the API and dashboard
  tasks.py                 the steps, shared by Airflow and the CLI
  cli.py                   lanka-pipeline run | backfill | status | train | publish | dbt | seeds
api/main.py                REST API (FastAPI)
dashboard/app.py           dashboard (Streamlit); demo/ holds a snapshot for hosting without the pipeline
dbt/                       silver and gold models, tests, macros
airflow/dags/              the Airflow DAG
tests/                     pytest suite and recorded API fixtures
docs/                      architecture, ML, API, dashboard, data quality, governance, performance, runbook, deployment
Dockerfile (Airflow), Dockerfile.apps (API + dashboard), docker-compose.yml, .github/workflows/
```

## Documentation

* [Architecture](docs/architecture.md): diagrams, layers, design decisions
* [Forecasting model](docs/ml.md): features, backtest, promotion rule, results
* [API](docs/api.md): endpoints, examples, authentication
* [Dashboard](docs/dashboard.md): pages, design, hosting
* [Data quality](docs/data-quality.md): every rule and check, and how to read the results
* [Governance](docs/governance.md): lineage, sensitive data, access
* [Performance](docs/performance.md): measured run times and what makes them fast
* [Data dictionary](docs/data-dictionary.md): the gold, ml and serving tables
* [Runbook](docs/runbook.md): what each alert means and what to do
* [Deployment](docs/deployment.md): CLI, Docker/Airflow, API and dashboard, CI, configuration

## Licence

MIT. Exchange rates: [fawazahmed0/exchange-api](https://github.com/fawazahmed0/exchange-api) (CC0).
Weather: [Open-Meteo](https://open-meteo.com/) (CC BY 4.0).
