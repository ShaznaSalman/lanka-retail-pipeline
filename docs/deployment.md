# Deployment

The project runs in three ways, from the lightest to the production-like:

| | Needs | Use it for |
|---|---|---|
| [Command line](#1-command-line) | Python 3.11+ | Development, backfills, demos |
| [Docker Compose + Airflow](#2-airflow-with-docker-compose) | Docker | Running the scheduled DAG with the Airflow UI, the API and the dashboard |
| [Streamlit Community Cloud](dashboard.md#hosting-on-streamlit-community-cloud-free) | A free Streamlit account | A public link to the dashboard (demo snapshot) |
| [GitHub Actions](#3-continuous-integration) | Nothing locally | Every push: lint, tests, an offline pipeline run, and the DAG run inside the Docker image |

## 1. Command line

```bash
git clone https://github.com/ShaznaSalman/lanka-retail-pipeline.git
cd lanka-retail-pipeline
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements/dev.txt && pip install --no-deps -e .
cp .env.example .env                                     # then set PII_SALT

# offline demo: January 2025 from recorded API responses, no network needed (about a minute)
PIPELINE_OFFLINE=1 lanka-pipeline backfill --start 2025-01-01 --end 2025-01-31

# or the real thing: live FX and weather APIs, from January 2025 to yesterday
lanka-pipeline backfill --start 2025-01-01

lanka-pipeline status

uvicorn api.main:app                 # REST API on http://localhost:8000/docs
streamlit run dashboard/app.py       # dashboard on http://localhost:8501
```

On Windows PowerShell, set variables with `$env:PIPELINE_OFFLINE = "1"` before the command.

Then query the warehouse with the DuckDB CLI, Python, DBeaver or any BI tool that reads DuckDB:

```sql
SELECT * FROM gold.mart_daily_store_kpis ORDER BY sale_date DESC, net_revenue_lkr DESC LIMIT 10;
```

To schedule without Airflow, a cron entry is enough:

```cron
0 2 * * *  cd /srv/lanka-retail-pipeline && .venv/bin/lanka-pipeline run >> logs/pipeline.log 2>&1
```

## 2. Airflow with Docker Compose

```bash
cp .env.example .env
docker compose up --build
```

* Airflow UI: <http://localhost:8080> (local development mode: no login).
* REST API: <http://localhost:8000/docs>; dashboard: <http://localhost:8501>. Both come from `Dockerfile.apps`
  (python:3.12-slim, non-root user) and mount `./data` read-only.
* The DAG `lanka_retail_daily` is paused when it first appears; switch it on, or trigger a run.
* Postgres holds Airflow's own metadata; the warehouse is the DuckDB file in `./data`, shared with the host.
* Load history first, inside the container:

  ```bash
  docker compose exec airflow lanka-pipeline backfill --start 2025-01-01
  ```

The image ([`Dockerfile`](../Dockerfile)) is `apache/airflow:3.4.0-python3.12` with:

* the `pipeline` package installed next to Airflow (with Airflow's version pinned so pip cannot change it);
* dbt in a separate virtualenv at `/opt/dbt-venv`, so Airflow's and dbt's dependencies never conflict;
* a build-time `dbt parse`, so an image with a broken dbt project fails to build.

## 3. Continuous integration

Two workflows run on every push and pull request:

| Workflow | Steps |
|---|---|
| [`ci.yml`](../.github/workflows/ci.yml) | `ruff` → `pytest` (unit tests and an end-to-end run with dbt) → offline backfill of January 2025 + one incremental day + `dbt source freshness` + `dbt docs generate`. The dbt docs site and the health report are uploaded as the `dbt-docs-and-report` artifact |
| [`e2e-airflow.yml`](../.github/workflows/e2e-airflow.yml) | Builds the Airflow image, checks the DAG imports, backfills two weeks, runs `airflow dags test lanka_retail_daily` for the next day and asserts that all 9 tasks succeeded; then builds the apps image and checks that the API and dashboard serve the snapshot that run published |

CI uses `PIPELINE_OFFLINE=1`: API responses come from `tests/fixtures`, recorded from the real APIs with
`python scripts/record_fixtures.py`, so builds never fail because a public API is slow.

## Configuration

All settings are environment variables ([`pipeline/config.py`](../pipeline/config.py)):

| Variable | Default | Purpose |
|---|---|---|
| `PIPELINE_DATA_DIR` | `./data` | Landing zone and Parquet lake |
| `DUCKDB_PATH` | `./data/warehouse/lanka_retail.duckdb` | Warehouse file |
| `DBT_PROJECT_DIR` | `./dbt` | dbt project |
| `DBT_BIN` | `dbt` | dbt executable (`/opt/dbt-venv/bin/dbt` in the image) |
| `PII_SALT` | `local-dev-salt` | **Secret.** Salt for hashing emails |
| `SLACK_WEBHOOK_URL` | empty | **Secret.** Post alerts to Slack |
| `PIPELINE_OFFLINE` | `0` | `1` = read API responses from fixtures |
| `PIPELINE_FIXTURES_DIR` | `./tests/fixtures` | Where the fixtures are |
| `LANDING_RETENTION_DAYS` | `7` | Days raw files stay in the landing zone |
| `HTTP_TIMEOUT` | `30` | Seconds per API request |
| `SERVING_DB_PATH` | `./data/serving/lanka_retail_serving.duckdb` | Snapshot the API and dashboard read |
| `API_KEY` | empty | **Secret.** If set, the REST API requires `X-API-Key` (except `/health`) |

## Moving to a cloud warehouse

The models use standard SQL with a few DuckDB conveniences (`ASOF JOIN`, `GROUP BY ALL`, `generate_series`).
To run on Snowflake, BigQuery or Postgres:

1. Add the adapter (`dbt-snowflake`, …) and a target in `dbt/profiles.yml`.
2. Load bronze there instead of DuckDB: point `pipeline/warehouse.py` at the new connection, or load the
   Parquet lake from object storage (S3, GCS) with the warehouse's own loader.
3. Replace the DuckDB-specific SQL in `int_fx_daily_filled` (ASOF join → a window over a date spine) and
   `dim_date` (`generate_series` → the adapter's date spine).
4. Move `data/lake` to object storage and the landing zone to an SFTP drop or a bucket with event triggers.

At that point the Airflow DAG stays the same.
