# Data dictionary (gold layer)

Amounts are in Sri Lankan rupees (LKR) unless the column ends in `_usd`. Dates are business dates in
Asia/Colombo time. The full, generated documentation, with every column and the lineage graph, is the dbt docs
site (`lanka-pipeline dbt -- docs generate`, or the `dbt-docs-and-report` artifact of any CI run).

## fct_sales_lines

Grain: one row per receipt line. Incremental by `sale_date`.

| Column | Type | Description |
|---|---|---|
| `sale_line_id` | varchar | `transaction_id` + `-` + `line_no`; primary key |
| `transaction_id` | varchar | Receipt: `store-yyyymmdd-sequence` |
| `line_no` | integer | Line within the receipt |
| `sale_date` | date | Business date |
| `sold_at` | timestamp | Local time of sale |
| `sale_hour` | integer | Hour of `sold_at` |
| `store_id` | varchar | → `dim_store` |
| `sku` | varchar | → `dim_product` |
| `customer_id` | varchar | → `dim_customer`; null for walk-in shoppers |
| `is_loyalty_sale` | boolean | A loyalty member was identified |
| `payment_method` | varchar | Cash, Card, LankaQR, Mobile wallet |
| `quantity` | integer | Units; negative for a return |
| `is_return` | boolean | `quantity < 0` |
| `unit_price_lkr` | decimal | Shelf price per unit |
| `discount_lkr` | decimal | Discount on the line |
| `gross_sales_lkr` | decimal | `quantity × unit_price_lkr` |
| `net_sales_lkr` | decimal | Gross minus discount |
| `cost_of_goods_lkr` | decimal | `quantity × unit cost` from the product catalogue |
| `gross_margin_lkr` | decimal | Net sales minus cost of goods |
| `fx_usd_lkr` | double | Rupees per US dollar on the sale date (last published rate if none that day) |
| `net_sales_usd` | double | `net_sales_lkr / fx_usd_lkr` |
| `source_file`, `ingested_at` | | Lineage: the landing file and when it was loaded |

## Dimensions

| Table | Key | Columns |
|---|---|---|
| `dim_date` | `date_day` | year, quarter, month, month_name, year_month, iso_week, iso_day_of_week, day_name, is_weekend, is_new_year_season (12–15 April), is_december |
| `dim_store` | `store_id` | store_name, city, province, latitude, longitude, size_factor (relative footfall), opened_on, planned_closed_days |
| `dim_product` | `sku` | product_name, category, list_price_lkr, unit_cost_lkr, list_margin_pct |
| `dim_customer` | `customer_id` | email_sha256 (salted hash, no email), home_store_id, signup_date, marketing_opt_in, first/last_purchase_date, lifetime_transactions, lifetime_net_sales_lkr |

## Marts

### mart_daily_store_kpis — one row per store and trading day

`transactions`, `lines`, `units`, `gross_sales_lkr`, `discount_lkr`, `net_revenue_lkr`, `cost_of_goods_lkr`,
`gross_margin_lkr`, `net_revenue_usd`, `loyalty_transactions`, `return_lines`, `cash_transactions`,
`lankaqr_transactions`, `fx_usd_lkr`, `avg_basket_lkr`, `gross_margin_pct`, `loyalty_share`, and the day's
weather in the store's city: `precipitation_mm`, `rain_band`, `temp_max_c`.

### mart_monthly_pnl — one row per store and month

`trading_days`, `net_revenue_lkr`, `cost_of_goods_lkr`, `net_revenue_usd`, `gross_profit_lkr`,
`operating_costs_lkr` (monthly rent, staff, utilities and marketing budgets, prorated by trading days),
`operating_profit_lkr`, `operating_margin_pct`.

### mart_customer_rfm — one row per loyalty member who has bought

`last_purchase_date`, `recency_days`, `frequency` (receipts), `monetary_lkr`, `r_score`/`f_score`/`m_score`
(quintiles, 5 = best), `segment` (Champions, Loyal, New or occasional, At risk, Hibernating), `home_store_id`,
`marketing_opt_in`.

### mart_weather_impact — one row per rain band

`store_days`, `avg_precipitation_mm`, `avg_traffic_index` (transactions ÷ the store's average for the same
weekday and month), `traffic_vs_normal`.

### ml_store_daily_features — one row per store and day, for forecasting

Target `target_net_revenue_lkr`; features `revenue_lag_7/14/28`, `revenue_mean_prev_7/28`,
`transactions_mean_prev_28` (all from earlier days only, so no leakage), calendar flags, `precipitation_mm`,
`temp_max_c`, `fx_usd_lkr`, `size_factor`, `store_age_days`.

## ml schema (written by `pipeline/forecast.py` and `pipeline/ml.py`)

| Table | Contents |
|---|---|
| `ml.store_revenue_forecast` | Per run (`forecast_origin`) and `method` (`weekday_mean_8w` = baseline, `hgb_YYYYMMDD` = model): 28 days of forecast revenue per store with an 80 % interval |
| `ml.forecast_backtest` | Per run: the baseline applied 28 days earlier, scored against what happened (MAPE, bias) |
| `ml.model_registry` | One row per trained model: backtest period and folds, daily and weekly MAPE for model and baseline, bias, interval coverage, `promoted`, `is_champion`, parameters, features, saved-model path |
| `ml.model_backtest` | Model and baseline MAPE per backtest block |
| `ml.feature_importance` | Permutation importance per feature |

## Serving snapshot (`data/serving/lanka_retail_serving.duckdb`, read by the API and dashboard)

`meta` (published_at, data_through, champion_model), `stores`, `products`, `daily_store_kpis`, `monthly_pnl`,
`weather_impact`, `category_monthly`, `payment_monthly`, `hourly_traffic` (last 13 weeks), `customer_segments`
(segment totals only), `forecasts` (latest origin), `model_registry`, `model_backtest`, `feature_importance`,
`pipeline_runs`, `dq_results` (last 120 days), `alerts`, `file_summary`, `quarantine_monthly`.

## ops schema (observability)

| Table | Contents |
|---|---|
| `ops.file_manifest` | Every landing file: SHA-256, business date, store, rows, status (`loaded` / `rejected`), schema notes, Parquet path, run id |
| `ops.pipeline_runs` | Every task run: start, end, duration, status, rows in and out, error |
| `ops.dq_results` | Every check result: dataset, check, severity, status, failed rows, details |
| `ops.alerts` | Every alert raised, and where it was delivered |
