"""
Revenue forecasting model: gradient-boosted trees that must beat the baseline before they are used.

Task
    At the end of day `origin`, forecast each store's net revenue for origin+1 ... origin+28.
    Every feature uses only data up to `origin` (no leakage): recent averages, the baseline's own weekday
    average, last year's revenue around the target date (seasonality: New Year in April, December), calendar
    flags, store size and age. The target is log(revenue / the store's last-28-day average), so one model serves
    large and small stores and copes with growth.

Evaluation: rolling-origin backtest (expanding window)
    The last 52 weekly origins are split into 13 blocks of 4. For each block, a model is trained only on rows
    whose target date is before the block starts, then scored on the block. Model and baseline are scored on
    exactly the same rows. Two metrics: MAPE on daily revenue, and MAPE on weekly totals (what store managers plan
    with). The model is promoted only if it beats the baseline on daily MAPE and is at least 10 % better on weekly
    MAPE. Otherwise the previous champion, or the baseline, stays in use.

Intervals
    The 80 % interval comes from the backtest's own errors (10th and 90th percentile of log(actual / forecast)).
    It is calibrated on the first blocks and its coverage reported on the last ones, which it has not seen.

Production
    After evaluation the model is refitted on all history, saved with joblib under data/models/, and recorded in
    ml.model_registry with its metrics, per-block results (ml.model_backtest) and feature importances.
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict
from datetime import date, datetime, timedelta

import duckdb
import joblib
import numpy as np
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.inspection import permutation_importance

from . import forecast
from .config import Settings

log = logging.getLogger(__name__)

HORIZON = 28
BACKTEST_WEEKS, FOLD_WEEKS, CALIBRATION_FOLDS = 52, 4, 9
MIN_WEEKLY_IMPROVEMENT = 0.10  # relative: weekly MAPE must be at least 10 % lower than the baseline's
RETRAIN_EVERY_DAYS = 7
PARAMS = {
    "loss": "quantile",
    "quantile": 0.5,
    "max_iter": 300,
    "learning_rate": 0.05,
    "max_leaf_nodes": 31,
    "min_samples_leaf": 40,
    "l2_regularization": 1.0,
    "random_state": 42,
}
FEATURES = [
    "horizon",
    "dow",
    "month",
    "day_of_month",
    "is_weekend",
    "is_new_year_season",
    "is_december",
    "wd_ratio",
    "mean7_ratio",
    "mean56_ratio",
    "yoy_ratio",
    "size_factor",
    "store_age_days",
    "store_code",
]
CATEGORICAL = ["store_code", "dow"]

DDL = """
CREATE SCHEMA IF NOT EXISTS ml;
CREATE TABLE IF NOT EXISTS ml.model_registry (
    model_version VARCHAR PRIMARY KEY, trained_at TIMESTAMP, trained_through DATE, algorithm VARCHAR,
    train_rows INTEGER, backtest_rows INTEGER, backtest_from DATE, backtest_to DATE, folds INTEGER,
    mape DOUBLE, baseline_mape DOUBLE, weekly_mape DOUBLE, baseline_weekly_mape DOUBLE, bias_pct DOUBLE,
    interval_coverage DOUBLE, promoted BOOLEAN, is_champion BOOLEAN, artifact_path VARCHAR,
    features VARCHAR, params VARCHAR);
CREATE TABLE IF NOT EXISTS ml.model_backtest (
    model_version VARCHAR, fold_start DATE, fold_end DATE, rows INTEGER, mape DOUBLE, baseline_mape DOUBLE);
CREATE TABLE IF NOT EXISTS ml.feature_importance (model_version VARCHAR, feature VARCHAR, importance DOUBLE);
"""


def _dataset_sql(with_actuals: bool) -> str:
    """One row per (origin, store, horizon). `$origins` is a list of origin dates."""
    return f"""
    WITH k AS (SELECT store_id, sale_date, net_revenue_lkr AS rev FROM gold.mart_daily_store_kpis),
    o AS (SELECT CAST(unnest($origins) AS DATE) AS origin),
    hist AS (
        SELECT o.origin, k.store_id,
               avg(rev) FILTER (WHERE k.sale_date > o.origin - 7)  AS mean_7,
               avg(rev) FILTER (WHERE k.sale_date > o.origin - 28) AS mean_28,
               avg(rev)                                             AS mean_56,
               count(*) FILTER (WHERE k.sale_date > o.origin - 7)  AS days_7
        FROM o JOIN k ON k.sale_date <= o.origin AND k.sale_date > o.origin - 56
        GROUP BY ALL),
    wd AS (
        SELECT o.origin, k.store_id, dayofweek(k.sale_date) AS dow, avg(rev) AS wd_mean_8w
        FROM o JOIN k ON k.sale_date <= o.origin AND k.sale_date > o.origin - 56
        GROUP BY ALL),
    -- last year's level just before the origin, to turn last year's target-date revenue into a seasonal ratio
    ly_base AS (
        SELECT o.origin, k.store_id, avg(rev) AS ly_base
        FROM o JOIN k ON k.sale_date <= o.origin - 364 AND k.sale_date > o.origin - 364 - 28
        GROUP BY ALL),
    grid AS (
        SELECT h.*, CAST(g.horizon AS INTEGER) AS horizon,
               CAST(h.origin + CAST(g.horizon AS INTEGER) AS DATE) AS target_date
        FROM hist h, range(1, {HORIZON + 1}) AS g(horizon)
        WHERE h.days_7 >= 3 AND h.mean_28 > 0),
    ly AS (
        SELECT g.origin, g.store_id, g.horizon, avg(k.rev) AS ly_rev
        FROM grid g JOIN k ON k.store_id = g.store_id
             AND k.sale_date BETWEEN g.target_date - 367 AND g.target_date - 361
        GROUP BY ALL)
    SELECT
        g.origin, g.store_id, g.target_date, g.horizon,
        dayofweek(g.target_date)                         AS dow,
        month(g.target_date)                             AS month,
        day(g.target_date)                               AS day_of_month,
        CAST(d.is_weekend AS INTEGER)                    AS is_weekend,
        CAST(d.is_new_year_season AS INTEGER)            AS is_new_year_season,
        CAST(d.is_december AS INTEGER)                   AS is_december,
        g.mean_28,
        wd.wd_mean_8w                                    AS baseline,
        wd.wd_mean_8w / g.mean_28                        AS wd_ratio,
        g.mean_7 / g.mean_28                             AS mean7_ratio,
        g.mean_56 / g.mean_28                            AS mean56_ratio,
        ly.ly_rev / lb.ly_base                           AS yoy_ratio,
        s.size_factor,
        g.target_date - s.opened_on                      AS store_age_days,
        CAST(substr(g.store_id, 2) AS INTEGER)           AS store_code
        {", a.rev AS actual" if with_actuals else ""}
    FROM grid g
    JOIN gold.dim_date d ON d.date_day = g.target_date
    JOIN gold.dim_store s ON s.store_id = g.store_id
    JOIN wd ON wd.origin = g.origin AND wd.store_id = g.store_id AND wd.dow = dayofweek(g.target_date)
    LEFT JOIN ly ON ly.origin = g.origin AND ly.store_id = g.store_id AND ly.horizon = g.horizon
    LEFT JOIN ly_base lb ON lb.origin = g.origin AND lb.store_id = g.store_id
    {"JOIN k a ON a.store_id = g.store_id AND a.sale_date = g.target_date AND a.rev > 0" if with_actuals else ""}
    ORDER BY g.origin, g.store_id, g.horizon"""


def build_dataset(con: duckdb.DuckDBPyConnection, origins: list[date], with_actuals: bool) -> dict[str, np.ndarray]:
    if not origins:
        return {}
    data = con.execute(_dataset_sql(with_actuals), {"origins": origins}).fetchnumpy()
    data["origin"] = np.asarray(data["origin"]).astype("datetime64[D]")
    data["target_date"] = np.asarray(data["target_date"]).astype("datetime64[D]")
    return data


def _subset(data: dict[str, np.ndarray], mask: np.ndarray) -> dict[str, np.ndarray]:
    return {k: v[mask] for k, v in data.items()}


def _matrix(data: dict[str, np.ndarray]) -> np.ndarray:
    return np.column_stack([np.asarray(data[f], dtype=float) for f in FEATURES])


def _target(data: dict[str, np.ndarray]) -> np.ndarray:
    return np.log(np.asarray(data["actual"], dtype=float) / np.asarray(data["mean_28"], dtype=float))


def _fit(data: dict[str, np.ndarray]) -> HistGradientBoostingRegressor:
    model = HistGradientBoostingRegressor(categorical_features=[FEATURES.index(c) for c in CATEGORICAL], **PARAMS)
    return model.fit(_matrix(data), _target(data))


def _predict(model: HistGradientBoostingRegressor, data: dict[str, np.ndarray]) -> np.ndarray:
    return np.asarray(data["mean_28"], dtype=float) * np.exp(model.predict(_matrix(data)))


def _mape(actual: np.ndarray, pred: np.ndarray) -> float:
    return float(np.mean(np.abs(actual - pred) / actual))


def _weekly_mape(data: dict[str, np.ndarray], pred: np.ndarray, other: np.ndarray) -> tuple[float, float]:
    """MAPE of weekly totals (store, origin, forecast week) for two forecasts."""
    sums: dict[tuple, list[float]] = defaultdict(lambda: [0.0, 0.0, 0.0])
    for i, key in enumerate(zip(data["store_id"], data["origin"], (data["horizon"] - 1) // 7, strict=True)):
        s = sums[key]
        s[0] += data["actual"][i]
        s[1] += pred[i]
        s[2] += other[i]
    w = np.array(list(sums.values()))
    return _mape(w[:, 0], w[:, 1]), _mape(w[:, 0], w[:, 2])


def weekly_origins(first: date, last_known: date) -> list[date]:
    """Weekly origins ending 28 days before the last known day, so every target has an actual."""
    last_origin = last_known - timedelta(days=HORIZON)
    start = first + timedelta(days=56)
    n = (last_origin - start).days // 7
    return [last_origin - timedelta(days=7 * i) for i in range(n, -1, -1)]


def champion(con: duckdb.DuckDBPyConnection) -> tuple[str, str] | None:
    con.execute(DDL)
    row = con.execute("SELECT model_version, artifact_path FROM ml.model_registry WHERE is_champion").fetchone()
    return (row[0], row[1]) if row else None


def needs_training(con: duckdb.DuckDBPyConnection, day: date) -> bool:
    con.execute(DDL)
    last = con.execute("SELECT max(trained_through) FROM ml.model_registry").fetchone()[0]
    return last is None or (day - last).days >= RETRAIN_EVERY_DAYS


def train(
    settings: Settings,
    con: duckdb.DuckDBPyConnection,
    day: date,
    backtest_weeks: int = BACKTEST_WEEKS,
    fold_weeks: int = FOLD_WEEKS,
    calibration_folds: int = CALIBRATION_FOLDS,
) -> dict:
    """Backtest, register, and promote if better than the baseline. `day` is the last day with sales."""
    con.execute(DDL)
    first = con.execute("SELECT min(sale_date) FROM gold.mart_daily_store_kpis").fetchone()[0]
    origins = weekly_origins(first, day) if first else []
    if len(origins) < backtest_weeks + 12:
        log.warning("not enough history to train a model: %s weekly origins", len(origins))
        return {"trained": False, "reason": f"not enough history ({len(origins)} weekly origins)"}

    data = build_dataset(con, origins, with_actuals=True)
    test_origins = origins[-backtest_weeks:]
    folds = [test_origins[i : i + fold_weeks] for i in range(0, backtest_weeks, fold_weeks)]

    # rolling-origin backtest
    parts, fold_rows, last_fold = [], [], None
    for block in folds:
        start, end = np.datetime64(block[0]), np.datetime64(block[-1])
        train_part = _subset(data, data["origin"] + HORIZON < start)
        test_part = _subset(data, (data["origin"] >= start) & (data["origin"] <= end))
        model = _fit(train_part)
        pred = _predict(model, test_part)
        parts.append((test_part, pred))
        fold_rows.append(
            (
                block[0],
                block[-1] + timedelta(days=HORIZON),
                len(pred),
                _mape(test_part["actual"], pred),
                _mape(test_part["actual"], test_part["baseline"]),
            )
        )
        last_fold = (model, test_part)

    bt = {k: np.concatenate([p[0][k] for p in parts]) for k in parts[0][0]}
    pred = np.concatenate([p[1] for p in parts])
    actual, baseline = np.asarray(bt["actual"], dtype=float), np.asarray(bt["baseline"], dtype=float)
    mape, base_mape = _mape(actual, pred), _mape(actual, baseline)
    weekly, base_weekly = _weekly_mape(bt, pred, baseline)
    bias = float(np.mean((pred - actual) / actual))

    # interval from backtest errors: calibrate on the first folds, measure coverage on the rest
    log_err = np.log(actual / pred)
    n_cal = sum(len(p[1]) for p in parts[:calibration_folds])
    lo, hi = np.quantile(log_err[:n_cal], [0.1, 0.9])
    coverage = float(np.mean((log_err[n_cal:] >= lo) & (log_err[n_cal:] <= hi)))
    interval = [float(x) for x in np.quantile(log_err, [0.1, 0.9])]

    promoted = mape < base_mape and weekly <= (1 - MIN_WEEKLY_IMPROVEMENT) * base_weekly

    model, test_part = last_fold
    imp = permutation_importance(
        model, _matrix(test_part), _target(test_part), n_repeats=5, random_state=0, scoring="neg_mean_absolute_error"
    )

    final = _fit(data)
    version = f"hgb_{day:%Y%m%d}"
    path = settings.data_dir / "models" / f"{version}.joblib"
    path.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({"model": final, "features": FEATURES, "interval_log": interval, "version": version}, path)

    params = {
        **PARAMS,
        "horizon": HORIZON,
        "backtest_weeks": backtest_weeks,
        "fold_weeks": fold_weeks,
        "min_weekly_improvement": MIN_WEEKLY_IMPROVEMENT,
    }
    con.execute("BEGIN")
    try:
        for table in ("model_registry", "model_backtest", "feature_importance"):
            con.execute(f"DELETE FROM ml.{table} WHERE model_version = ?", [version])
        if promoted:
            con.execute("UPDATE ml.model_registry SET is_champion = false")
        con.execute(
            "INSERT INTO ml.model_registry VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                version,
                datetime.now(),
                day,
                "HistGradientBoostingRegressor (median)",
                len(data["actual"]),
                len(actual),
                folds[0][0],
                folds[-1][-1] + timedelta(days=HORIZON),
                len(folds),
                mape,
                base_mape,
                weekly,
                base_weekly,
                bias,
                coverage,
                promoted,
                promoted,
                str(path),
                json.dumps(FEATURES),
                json.dumps(params),
            ],
        )
        con.executemany("INSERT INTO ml.model_backtest VALUES (?, ?, ?, ?, ?, ?)", [(version, *r) for r in fold_rows])
        con.executemany(
            "INSERT INTO ml.feature_importance VALUES (?, ?, ?)",
            [(version, f, float(v)) for f, v in zip(FEATURES, imp.importances_mean, strict=True)],
        )
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    log.info(
        "model %s: daily MAPE %.3f vs baseline %.3f, weekly %.3f vs %.3f, coverage %.2f, promoted=%s",
        version,
        mape,
        base_mape,
        weekly,
        base_weekly,
        coverage,
        promoted,
    )
    return {
        "trained": True,
        "model_version": version,
        "mape": round(mape, 4),
        "baseline_mape": round(base_mape, 4),
        "weekly_mape": round(weekly, 4),
        "baseline_weekly_mape": round(base_weekly, 4),
        "interval_coverage": round(coverage, 3),
        "promoted": promoted,
    }


def predict(con: duckdb.DuckDBPyConnection, origin: date) -> dict:
    """Write the champion model's 28-day forecast from `origin` into ml.store_revenue_forecast."""
    champ = champion(con)
    if champ is None:
        return {"forecast_rows": 0, "model_version": None}
    version, path = champ
    bundle = joblib.load(path)
    data = build_dataset(con, [origin], with_actuals=False)
    con.execute(forecast.DDL)
    con.execute("DELETE FROM ml.store_revenue_forecast WHERE forecast_origin = ? AND method = ?", [origin, version])
    if not data or len(data["store_id"]) == 0:
        return {"forecast_rows": 0, "model_version": version}
    point = _predict(bundle["model"], data)
    lo, hi = np.exp(bundle["interval_log"][0]), np.exp(bundle["interval_log"][1])
    now = datetime.now()
    con.executemany(
        "INSERT INTO ml.store_revenue_forecast VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [
            (origin, str(s), d.item(), float(p), float(p * lo), float(p * hi), version, now)
            for s, d, p in zip(data["store_id"], data["target_date"], point, strict=True)
        ],
    )
    return {"forecast_rows": len(point), "model_version": version}
