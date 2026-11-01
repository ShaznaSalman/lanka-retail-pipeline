"""
Serving layer: a small read-only DuckDB file for the API and the dashboard, rebuilt at the end of every run.

Why a separate file
  * DuckDB allows one writer at a time. If the API read the warehouse directly, every nightly run would lock it
    out. Readers open this snapshot instead, and it is swapped in atomically when a new one is ready.
  * It holds only aggregated, pseudonymous data. Customer-level rows (even hashed) stay in the warehouse;
    the apps see segment counts, not people.
  * It is small (a few MB), so it can be shipped with the dashboard for a public demo.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime

import duckdb

from . import forecast, ml
from .config import Settings

log = logging.getLogger(__name__)

TABLES: dict[str, str] = {
    "stores": "SELECT * FROM gold.dim_store",
    "products": "SELECT * FROM gold.dim_product",
    "daily_store_kpis": "SELECT * FROM gold.mart_daily_store_kpis",
    "monthly_pnl": "SELECT * FROM gold.mart_monthly_pnl",
    "weather_impact": "SELECT * FROM gold.mart_weather_impact",
    "category_monthly": """
        SELECT date_trunc('month', f.sale_date)::DATE AS month, f.store_id, p.category,
               sum(f.quantity) AS units, sum(f.net_sales_lkr) AS net_sales_lkr, sum(f.gross_margin_lkr) AS gross_margin_lkr
        FROM gold.fct_sales_lines f JOIN gold.dim_product p USING (sku) GROUP BY ALL""",
    "payment_monthly": """
        SELECT date_trunc('month', sale_date)::DATE AS month, store_id, payment_method,
               count(DISTINCT transaction_id) AS receipts, sum(net_sales_lkr) AS net_sales_lkr
        FROM gold.fct_sales_lines GROUP BY ALL""",
    "hourly_traffic": """
        SELECT store_id, isodow(sale_date) AS iso_day_of_week, sale_hour,
               count(DISTINCT transaction_id) / count(DISTINCT sale_date) AS avg_receipts
        FROM gold.fct_sales_lines
        WHERE sale_date > (SELECT max(sale_date) FROM gold.fct_sales_lines) - 91
        GROUP BY ALL""",
    # aggregated: no customer ids or hashes leave the warehouse
    "customer_segments": """
        SELECT segment, home_store_id AS store_id, count(*) AS members, avg(recency_days) AS avg_recency_days,
               avg(frequency) AS avg_receipts, sum(monetary_lkr) AS net_sales_lkr,
               avg(CAST(marketing_opt_in AS INTEGER)) AS opt_in_share
        FROM gold.mart_customer_rfm GROUP BY ALL""",
    "forecasts": """
        SELECT * FROM ml.store_revenue_forecast
        WHERE forecast_origin = (SELECT max(forecast_origin) FROM ml.store_revenue_forecast)""",
    "model_registry": "SELECT * EXCLUDE (artifact_path) FROM ml.model_registry",
    "model_backtest": "SELECT * FROM ml.model_backtest",
    "feature_importance": "SELECT * FROM ml.feature_importance",
    "pipeline_runs": "SELECT * FROM ops.pipeline_runs WHERE started_at > now() - INTERVAL 120 DAY OR task = 'dbt_build'",
    "dq_results": """
        SELECT * FROM ops.dq_results
        WHERE logical_date > (SELECT max(logical_date) FROM ops.dq_results) - 120""",
    "alerts": "SELECT * FROM ops.alerts ORDER BY raised_at DESC LIMIT 500",
    "file_summary": """
        SELECT drop_date, source, status, count(*) AS files, sum(rows_in_file) AS rows,
               count(*) FILTER (WHERE schema_notes IS NOT NULL) AS files_with_schema_notes
        FROM ops.file_manifest GROUP BY ALL""",
    "quarantine_monthly": """
        SELECT date_trunc('month', _business_date)::DATE AS month, _dq_issue AS rules_broken, count(*) AS rows
        FROM bronze.sales_quarantine GROUP BY ALL""",
}


def publish(settings: Settings, con: duckdb.DuckDBPyConnection) -> dict:
    """Build the snapshot next to the target and swap it in."""
    con.execute(ml.DDL)
    con.execute(forecast.DDL)
    target = settings.serving_path
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.stem + ".building.duckdb")
    tmp.unlink(missing_ok=True)
    counts = {}
    con.execute(f"ATTACH '{tmp.as_posix()}' AS srv")
    try:
        for name, sql in TABLES.items():
            con.execute(f"CREATE TABLE srv.{name} AS {sql}")
            counts[name] = con.execute(f"SELECT count(*) FROM srv.{name}").fetchone()[0]
        champ = ml.champion(con)
        con.execute(
            """CREATE TABLE srv.meta AS SELECT ?::TIMESTAMP AS published_at,
                       (SELECT max(sale_date) FROM gold.mart_daily_store_kpis) AS data_through, ? AS champion_model""",
            [datetime.now(), champ[0] if champ else None],
        )
    finally:
        con.execute("DETACH srv")
    for attempt in range(10):  # a reader may hold the old file open for a moment (Windows)
        try:
            os.replace(tmp, target)
            break
        except PermissionError:
            time.sleep(0.5 * (attempt + 1))
    else:
        raise RuntimeError(f"could not replace {target}: still in use")
    size = target.stat().st_size
    log.info("published serving snapshot %s (%.1f MB)", target, size / 1e6)
    return {"tables": len(counts), "rows": sum(counts.values()), "size_mb": round(size / 1e6, 2)}
