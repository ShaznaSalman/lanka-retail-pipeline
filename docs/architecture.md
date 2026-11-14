# Architecture

## System overview

```mermaid
flowchart LR
    subgraph Sources
        POS["Store POS exports<br/>CSV, one file per store per day<br/>(simulated)"]
        CRM["Loyalty CRM export<br/>CSV, new members<br/>(simulated)"]
        FX["currency-api<br/>daily USD rates<br/>(real, public)"]
        WX["Open-Meteo<br/>daily weather, 10 cities<br/>(real, public)"]
    end

    subgraph Landing["Landing zone (data/landing)"]
        L1["sales/drop_date=…/*.csv"]
        L2["customers/drop_date=…/*.csv"]
    end

    subgraph Lake["Parquet lake (data/lake)"]
        B1["bronze/sales_lines/business_date=…"]
        B2["bronze/customers/…"]
        B3["bronze/api/fx, api/weather (raw JSON)"]
        RJ["rejected/ (files that broke the contract)"]
    end

    subgraph DW["DuckDB warehouse"]
        BR["bronze.*<br/>as received + lineage"]
        Q["bronze.sales_quarantine"]
        SI["silver.*<br/>typed, de-duplicated"]
        GO["gold.*<br/>facts, dimensions, marts"]
        ML["ml.*<br/>forecasts + backtests"]
        OPS["ops.*<br/>manifest, runs, checks, alerts"]
    end

    POS --> L1
    CRM --> L2
    L1 & L2 -->|"ingest: contract check,<br/>row rules, PII hashing"| BR
    L1 & L2 --> B1 & B2
    L1 -.->|rejected| RJ
    BR -.->|"rows breaking rules"| Q
    FX & WX -->|"extract: retries,<br/>fallback URLs"| BR
    FX & WX --> B3
    BR -->|dbt| SI -->|dbt| GO --> ML
    GO & ML --> SRV["serving snapshot<br/>(read-only, aggregates)"]
    SRV --> API["REST API (FastAPI)"]
    SRV --> DASH["Dashboard (Streamlit)"]
    GO --> BI["BI tools / notebooks"]
    OPS --> ALERT["Alerts: ops.alerts + Slack"]
```

## Daily run (Airflow DAG `lanka_retail_daily`, 02:00 Asia/Colombo)

```mermaid
flowchart LR
    A[extract_apis] --> B[simulate_store_exports] --> C[ingest_files] --> D[validate]
    D --> E[dbt_build] --> F[post_load_checks] --> T[train_model] --> G[forecast_revenue] --> P[publish_serving]
    D -. "blocking failure<br/>(no sales at all)" .-x E
```

| Task | What it does | Writes |
|---|---|---|
| `extract_apis` | FX rates for the last 3 days that are missing, weather for the last 7 days (re-fetched: providers revise recent values) | `bronze.fx_rates`, `bronze.weather_daily`, raw JSON in the lake |
| `simulate_store_exports` | Stand-in for the stores' nightly upload: writes the day's CSV files into the landing zone | `data/landing` |
| `ingest_files` | New files only (SHA-256 manifest). Contract check, row rules, PII hashing, Parquet + bronze in one transaction. Purges landing files past retention | `bronze.*`, lake, `ops.file_manifest` |
| `validate` | Dataset checks for the business day: completeness, rejected files, schema drift, quarantine and duplicate rates, volume anomalies, API freshness | `ops.dq_results`, `ops.alerts` |
| `dbt_build` | Seeds, silver and gold models and their 58 tests, in dependency order; test results copied into `ops.dq_results` | `silver.*`, `gold.*` |
| `post_load_checks` | Reconciles gold with bronze for the day and checks gold freshness | `ops.dq_results` |
| `train_model` | Weekly: retrains the forecasting model, backtests it against the baseline over the last year, promotes it only if it is better ([details](ml.md)) | `ml.model_registry`, `ml.model_backtest`, `ml.feature_importance`, `data/models/` |
| `forecast_revenue` | 28-day revenue forecast per store from the baseline and from the champion model | `ml.store_revenue_forecast`, `ml.forecast_backtest` |
| `publish_serving` | Builds a small read-only DuckDB file with aggregates for the API and dashboard and swaps it in atomically | `data/serving/` |

The task bodies are plain Python functions in [`pipeline/tasks.py`](../pipeline/tasks.py). Airflow calls them, and so does the
command line, so a run behaves the same under Airflow, in CI and on a laptop.

## Medallion layers

```mermaid
flowchart TB
    subgraph bronze
        s1[sales_lines] ; s2[sales_quarantine] ; s3[customers] ; s4[fx_rates] ; s5[weather_daily]
    end
    subgraph silver
        t1[stg_sales_lines<br/><i>incremental</i>] ; t2[stg_customers] ; t3[stg_fx_rates] ; t4[stg_weather]
        i1[int_fx_daily_filled] ; i2[int_sales_enriched]
    end
    subgraph gold
        f1[fct_sales_lines<br/><i>incremental</i>]
        d1[dim_date] ; d2[dim_store] ; d3[dim_product] ; d4[dim_customer]
        m1[mart_daily_store_kpis] ; m2[mart_customer_rfm] ; m3[mart_weather_impact] ; m4[mart_monthly_pnl]
        m5[ml_store_daily_features]
    end
    seeds[(seeds: stores, cities,<br/>products, closures, costs)]
    s1 --> t1 ; s3 --> t2 ; s4 --> t3 --> i1 ; s5 --> t4
    t1 & i1 & t4 & seeds --> i2 --> f1
    t2 --> d4 ; f1 --> d4
    f1 --> m1 & m2 & m4
    seeds --> d2 & d3 & m4
    m1 --> m3 & m5
```

| Layer | Contains | Rules |
|---|---|---|
| **Bronze** | Data as received: every column text, plus lineage (`_source_file`, `_file_sha256`, `_row_number`, `_ingested_at`). Rows that break a contract rule are kept apart in `sales_quarantine` with the rule names | Append-only; never edited. Replayable from the Parquet lake |
| **Silver** | Typed, de-duplicated, conformed data. Exchange rates gap-filled day by day. Sales enriched with product cost, rate and weather | One row per business key; tested for uniqueness, nulls, ranges and references |
| **Gold** | Star schema (`fct_sales_lines` + dimensions) and marts for specific questions | Reconciled with bronze on every run |
| **ml** | Forecasts from the baseline and the champion model; model registry, backtests, feature importance | Features use only data up to the forecast origin (tested) |
| **Serving** | A separate DuckDB file with the aggregates the API and dashboard need | Read-only for the apps; no customer-level rows |

## Key design decisions

| Decision | Why |
|---|---|
| **DuckDB** as the warehouse | Columnar, fast and free: the whole project runs on a laptop and in CI with no cloud account. The SQL is standard, and dbt makes the move to Snowflake, BigQuery or Postgres mostly a change of adapter (see [deployment](deployment.md#moving-to-a-cloud-warehouse)). |
| **Data contracts in YAML** ([`pipeline/contracts`](../pipeline/contracts)) | The rules sit next to the code and are reviewed in pull requests. Each rule is a SQL condition evaluated in DuckDB, so one rule costs one expression, not a Python loop. |
| **Files are identified by SHA-256** | Re-running a day, or receiving the same file twice, never double-loads. A changed re-send is a new file, and silver keeps the latest copy of each line. |
| **Reject whole files only for schema problems** | A file the contract cannot read is rejected (the store must re-send). A file with a few bad rows still loads; the bad rows are quarantined with the reason. |
| **Incremental with a look-back** | `stg_sales_lines` and `fct_sales_lines` rebuild only the last 3 business dates on each run, so late files and re-sends are picked up, while daily cost stays flat as history grows. |
| **dbt in its own virtualenv** in the Airflow image | Airflow and dbt pin many of the same libraries. Separating them is the approach Airflow's docs recommend, and it avoids dependency conflicts. |
| **A serving snapshot for the apps** | DuckDB allows one writer at a time, so apps reading the warehouse would be locked out every night. The snapshot is rebuilt at the end of each run and swapped in atomically, so the API and dashboard always answer, and it only contains aggregated data. |
| **A model has to earn its place** | The baseline always runs. A trained model serves forecasts only after beating it in a year-long rolling backtest, and every version is kept with its metrics, so a worse model can never silently replace a better one. |
| **Task logic outside the DAG file** | The DAG file stays small. The same functions are unit-tested without Airflow, and the scheduler parses the DAG quickly because the imports happen inside the tasks. |
