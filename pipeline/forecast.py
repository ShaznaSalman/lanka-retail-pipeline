"""
Baseline revenue forecast per store, written to the ml schema for analysts and as a benchmark for ML models.

Method: for each store and weekday, the average net revenue of the last 8 weeks (a seasonal-naive baseline).
Each run also backtests the method: it forecasts the last 28 days from data available 28 days ago and stores the
mean absolute percentage error, so any better model has a number to beat.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta

import duckdb

HORIZON, HISTORY_DAYS = 28, 56

DDL = """
CREATE SCHEMA IF NOT EXISTS ml;
CREATE TABLE IF NOT EXISTS ml.store_revenue_forecast (
    forecast_origin DATE, store_id VARCHAR, forecast_date DATE, net_revenue_lkr_forecast DOUBLE,
    lower_80 DOUBLE, upper_80 DOUBLE, method VARCHAR, created_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS ml.forecast_backtest (
    forecast_origin DATE, store_id VARCHAR, horizon_days INTEGER, mape DOUBLE, bias_pct DOUBLE, days INTEGER,
    method VARCHAR, created_at TIMESTAMP);
"""
METHOD = "weekday_mean_8w"


def _forecast_sql() -> str:
    return f"""
    WITH hist AS (
        SELECT store_id, sale_date, net_revenue_lkr FROM gold.mart_daily_store_kpis
        WHERE sale_date BETWEEN $origin - INTERVAL {HISTORY_DAYS - 1} DAY AND $origin),
    profile AS (
        SELECT store_id, dayofweek(sale_date) AS dow, avg(net_revenue_lkr) AS mu,
               coalesce(stddev_samp(net_revenue_lkr), 0) AS sd
        FROM hist GROUP BY ALL),
    future AS (
        SELECT s.store_id, CAST(g.d AS DATE) AS forecast_date
        FROM (SELECT DISTINCT store_id FROM hist WHERE sale_date > $origin - INTERVAL 7 DAY) s,
             generate_series($origin + INTERVAL 1 DAY, $origin + INTERVAL {HORIZON} DAY, INTERVAL 1 DAY) AS g(d))
    SELECT f.store_id, f.forecast_date, p.mu AS fc, greatest(0, p.mu - 1.28 * p.sd) AS lo, p.mu + 1.28 * p.sd AS hi
    FROM future f JOIN profile p ON p.store_id = f.store_id AND p.dow = dayofweek(f.forecast_date)"""


def run(con: duckdb.DuckDBPyConnection, origin: date) -> dict:
    con.execute(DDL)
    now = datetime.now()
    fc = con.execute(_forecast_sql(), {"origin": origin}).fetchall()
    con.execute("DELETE FROM ml.store_revenue_forecast WHERE forecast_origin = ? AND method = ?", [origin, METHOD])
    if fc:
        con.executemany("INSERT INTO ml.store_revenue_forecast VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        [(origin, s, d, f, lo, hi, METHOD, now) for s, d, f, lo, hi in fc])

    back_origin = origin - timedelta(days=HORIZON)
    bt = con.execute(f"""
        WITH fc AS ({_forecast_sql()})
        SELECT fc.store_id, avg(abs(a.net_revenue_lkr - fc.fc) / a.net_revenue_lkr) AS mape,
               avg((fc.fc - a.net_revenue_lkr) / a.net_revenue_lkr) AS bias, count(*) AS days
        FROM fc JOIN gold.mart_daily_store_kpis a ON a.store_id = fc.store_id AND a.sale_date = fc.forecast_date
        WHERE a.net_revenue_lkr > 0 GROUP BY ALL""", {"origin": back_origin}).fetchall()
    con.execute("DELETE FROM ml.forecast_backtest WHERE forecast_origin = ? AND method = ?", [back_origin, METHOD])
    if bt:
        con.executemany("INSERT INTO ml.forecast_backtest VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        [(back_origin, s, HORIZON, m, b, n, METHOD, now) for s, m, b, n in bt])
    overall = sum(m * n for _, m, _, n in bt) / sum(n for *_, n in bt) if bt else None
    return {"forecast_rows": len(fc), "backtest_stores": len(bt), "backtest_mape": overall}
