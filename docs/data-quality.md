# Data quality

Quality is checked at three points. All results land in one table, `ops.dq_results`, so a single query
shows the health of any day.

```mermaid
flowchart LR
    F[file arrives] --> C1{"1. Contract<br/>schema"}
    C1 -- cannot map columns --> R[reject file<br/>+ critical alert]
    C1 -- ok / known drift --> C2{"2. Row rules"}
    C2 -- error rule broken --> Q[quarantine row]
    C2 -- warn rule broken --> W[keep row + warning]
    C2 -- ok --> B[bronze]
    W --> B
    B --> C3{"3. Dataset checks<br/>(validate task)"}
    C3 --> S[silver/gold via dbt] --> C4{"4. dbt tests +<br/>reconciliation"}
```

## 1. Schema contract (per file)

Each source has a contract in [`pipeline/contracts`](../pipeline/contracts): its columns, known aliases, expected
extra columns and row rules.

| Situation | Example in the data | Handling |
|---|---|---|
| Known rename | POS 5.2 at store S07 sends `unit_price` from 2026-03-01 | Mapped through `aliases`; noted in `ops.file_manifest.schema_notes`; warning check `schema_drift_handled` |
| Expected extra column | `pos_version` | Dropped; noted |
| Columns in another order | — | Mapped by name; noted |
| Unknown or missing column | S04 sends `item_code` instead of `sku` on 2026-08-12 | **Whole file rejected**, copied to `data/lake/rejected/`, critical alert. The corrected re-send (`…_resend.csv`) loads the next day |

## 2. Row rules (per row, at ingestion)

Each rule is a SQL condition; a row that breaks an **error** rule goes to `bronze.sales_quarantine` with the
names of every rule it broke, and a **warn** rule keeps the row and records the rule in `_dq_warning`.

| Rule | Severity | Catches |
|---|---|---|
| `transaction_id_present`, `transaction_id_format` | error | missing or malformed receipt ids |
| `line_no_integer` | error | non-numeric line numbers |
| `store_matches_file` | error | a row from another store inside a store's file |
| `sold_at_valid` | error | impossible timestamps such as `2025-02-31 25:61:00` |
| `sold_on_business_date` | error | a row belonging to another day |
| `sku_present`, `sku_in_catalogue` | error | missing or unknown products (referential integrity) |
| `quantity_nonzero_integer` | error | zero or absurd quantities (returns are negative and allowed) |
| `price_numeric`, `price_near_list_price` | error | prices with a slipped decimal point (×100) |
| `discount_valid` | error | negative or non-numeric discounts |
| `payment_method_known` | warn | new payment types (accepted values) |
| `customer_id_format` | warn | malformed loyalty ids |

## 3. Dataset checks (per business day, `validate` task)

| Check | Severity | Rule |
|---|---|---|
| `files_rejected` | error | any file rejected in today's drop |
| `schema_drift_handled` | warn | a file loaded through an alias or with extra columns |
| `stores_reported_today` | warn | an expected store has not sent its file (it may arrive late) |
| `stores_reported_after_late_window` | error | a store's file for yesterday is still missing after one late day |
| `has_rows` | error, **blocking** | no sales at all: the run stops before dbt |
| `quarantine_rate` | warn > 0.5 %, error > 2 % | share of rows quarantined, with a breakdown by rule |
| `duplicate_rate` | warn > 1 % | duplicate lines (silver removes them; this watches the source) |
| `row_count_anomaly` | warn | a store's volume below 50 % or above 180 % of its trailing 28-day median |
| `fx_rates.freshness` | warn | newest exchange rate older than 3 days |
| `weather_daily.complete_for_day` | warn | a city without weather for the day |

"Expected stores" come from the reference data: a store that has not opened yet, or is closed for renovation
or flooding, is not expected to send a file.

## 4. After the transformation

* **dbt tests** (58): uniqueness and not-null on every key, relationships between facts and dimensions,
  accepted values, value ranges (`accepted_range`, a generic test in [`dbt/macros`](../dbt/macros)), and
  singular tests in [`dbt/tests`](../dbt/tests): revenue reconciles from fact to mart, no sales while a store is
  closed, every line on its business date, no quarantined line in gold.
* **Reconciliation** (`post_load_checks`): unique lines in bronze for the day = lines in `gold.fct_sales_lines`.
* **Freshness**: gold's latest `sale_date` must be the business date; `dbt source freshness` checks bronze loads.

## Reading the results

```sql
-- anything that was not a pass in the last week
SELECT logical_date, dataset, check_name, status, failed_rows, details
FROM ops.dq_results
WHERE status <> 'pass' AND logical_date >= current_date - 7
ORDER BY logical_date DESC;

-- why rows were quarantined, by month
SELECT date_trunc('month', _business_date) AS month, _dq_issue, count(*)
FROM bronze.sales_quarantine GROUP BY ALL ORDER BY 1, 3 DESC;
```
