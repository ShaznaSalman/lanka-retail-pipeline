# Runbook

What to do when something goes wrong. Start with:

```bash
lanka-pipeline status          # freshness, task durations, failed checks, latest alerts
```

## Alerts and what they mean

| Alert | Likely cause | Action |
|---|---|---|
| `landing.files_rejected failed` | A store's export no longer matches the contract (new POS version, manual export) | Look at `schema_notes` in `ops.file_manifest` and the file in `data/lake/rejected/`. Ask the store to re-send, or, if it is a legitimate new format, add the alias to the contract (pull request), delete the file's `rejected` row from `ops.file_manifest`, put the file back in the landing zone and re-run the day |
| `stores_reported_after_late_window failed` | A store's file has not arrived one day after its business date | Check with the store. When the file arrives, the next run loads it and the 3-day look-back in dbt rebuilds that date |
| `quarantine_rate failed` (> 2 %) | Bad data at a store, or a catalogue change the contract does not know | `SELECT _dq_issue, count(*) FROM bronze.sales_quarantine WHERE _business_date = '…' GROUP BY 1`. If it is a new product, update `pipeline/reference.py` (the catalogue seed). Quarantined rows can be re-processed by re-sending the file |
| `has_rows failed` (run stopped) | No sales at all: the upload job or the landing zone is broken | Check the landing folder for the drop date. The DAG stops before dbt, so gold still shows the last good day |
| `dbt build failed` | A dbt test with `error` severity failed, or a SQL error | The alert body has the dbt summary; `dbt/target/run_results.json` has the details. Tests are also in `ops.dq_results` (`dataset = 'dbt'`) |
| `reconcile_bronze_gold failed` | Gold lost or duplicated lines | Usually an incremental model that missed a late file outside the look-back window: run `lanka-pipeline dbt -- build --full-refresh --select stg_sales_lines+` |
| `row_count_anomaly` warning | A store traded unusually: holiday, outage, or heavy rain | Usually informational. Compare with the weather and the calendar |
| `model … not promoted` (warning) | The weekly retrain did not beat the baseline by enough | Nothing breaks: the previous champion (or the baseline) keeps serving. Look at `ml.model_backtest` for the blocks where it lost; a recent shock (closure, new store) often explains it |
| API `/health` says `stale`, or returns 503 | The snapshot is older than 36 hours, or was never published | Check the last `publish_serving` run in `ops.pipeline_runs`; `lanka-pipeline publish` rebuilds it from the warehouse |
| FX `not published yet` (log warning) | The rates file for the day is not on the CDN yet | None: silver carries the last rate forward and records `days_carried_forward`; the next run fills the gap |

## Common operations

```bash
# re-run one business day (safe: files already loaded are skipped, dbt rebuilds the last 3 days)
lanka-pipeline run --date 2026-08-12

# load a range, e.g. after an outage
lanka-pipeline backfill --start 2026-08-10 --end 2026-08-14

# rebuild silver and gold from bronze (after a model change)
lanka-pipeline dbt -- build --full-refresh

# just the tests
lanka-pipeline dbt -- test

# retrain the model now, or rebuild the snapshot the API and dashboard read
lanka-pipeline train
lanka-pipeline publish
```

In Airflow: clear the failed task to retry it. Each task retries twice on its own, five minutes apart, before
it fails and alerts.

## Reprocessing from the lake

Bronze can be rebuilt from the Parquet lake, which holds every file as received:

```sql
-- example: inspect everything received for one day, including the rows that were quarantined
SELECT * FROM 'data/lake/bronze/sales_lines/business_date=2026-08-12/*.parquet';
```

## Where things are

| What | Where |
|---|---|
| Warehouse | `data/warehouse/lanka_retail.duckdb` (`DUCKDB_PATH`) |
| Files waiting to load | `data/landing/{sales,customers}/drop_date=…/` |
| Files as received (Parquet) | `data/lake/bronze/…` |
| Rejected files | `data/lake/rejected/` |
| Raw API responses | `data/lake/bronze/api/` |
| Task history | `ops.pipeline_runs` |
| Check results | `ops.dq_results` |
| Alerts | `ops.alerts` (and Slack, if `SLACK_WEBHOOK_URL` is set) |
