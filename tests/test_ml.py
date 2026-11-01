"""The forecasting model on synthetic data with a seasonal pattern the 8-week baseline cannot anticipate."""
from datetime import date, timedelta

import numpy as np
import pytest

from pipeline import ml

START, END = date(2024, 1, 1), date(2025, 12, 31)
MONTH = [0.9, 0.95, 1.0, 1.4, 1.0, 0.95, 1.0, 1.0, 0.95, 1.0, 1.05, 1.45]
WEEKDAY = [0.9, 0.9, 0.95, 1.0, 1.1, 1.3, 1.2]


@pytest.fixture
def gold(con):
    rng = np.random.default_rng(7)
    con.execute("CREATE SCHEMA gold")
    con.execute("""CREATE TABLE gold.dim_store AS SELECT * FROM (VALUES
                   ('S01', 1.5, DATE '2020-01-01'), ('S02', 1.0, DATE '2021-01-01'), ('S03', 0.7, DATE '2022-01-01'))
                   t(store_id, size_factor, opened_on)""")
    con.execute("""CREATE TABLE gold.dim_date AS
                   SELECT CAST(d AS DATE) AS date_day, isodow(d) IN (6, 7) AS is_weekend,
                          month(d) = 4 AND day(d) BETWEEN 12 AND 15 AS is_new_year_season, month(d) = 12 AS is_december
                   FROM generate_series(DATE '2023-01-01', DATE '2026-12-31', INTERVAL 1 DAY) t(d)""")
    rows, day = [], START
    while day <= END:
        for store, size in (("S01", 1.5), ("S02", 1.0), ("S03", 0.7)):
            mean = 500_000 * size * MONTH[day.month - 1] * WEEKDAY[day.weekday()]
            rows.append((store, day, float(mean * rng.normal(1, 0.08))))
        day += timedelta(days=1)
    con.execute("CREATE TABLE gold.mart_daily_store_kpis (store_id VARCHAR, sale_date DATE, net_revenue_lkr DOUBLE)")
    con.executemany("INSERT INTO gold.mart_daily_store_kpis VALUES (?, ?, ?)", rows)
    return con


def test_features_use_only_data_up_to_the_origin(gold):
    origin = date(2025, 6, 30)
    before = ml.build_dataset(gold, [origin], with_actuals=False)
    gold.execute("UPDATE gold.mart_daily_store_kpis SET net_revenue_lkr = net_revenue_lkr * 10 WHERE sale_date > ?", [origin])
    after = ml.build_dataset(gold, [origin], with_actuals=False)
    for f in ml.FEATURES:
        np.testing.assert_allclose(np.asarray(before[f], float), np.asarray(after[f], float), equal_nan=True, err_msg=f)
    assert len(before["store_id"]) == 3 * ml.HORIZON


def test_model_beats_baseline_and_is_promoted(settings, gold):
    out = ml.train(settings, gold, END, backtest_weeks=16, fold_weeks=4, calibration_folds=2)
    assert out["trained"] and out["promoted"], out
    assert out["weekly_mape"] < out["baseline_weekly_mape"]
    reg = gold.execute("SELECT is_champion, folds, artifact_path FROM ml.model_registry").fetchone()
    assert reg[0] and reg[1] == 4
    assert gold.execute("SELECT count(*) FROM ml.model_backtest").fetchone()[0] == 4
    assert gold.execute("SELECT count(*) FROM ml.feature_importance").fetchone()[0] == len(ml.FEATURES)

    res = ml.predict(gold, END)
    assert res == {"forecast_rows": 3 * ml.HORIZON, "model_version": out["model_version"]}
    lo, mid, hi = gold.execute("""SELECT min(lower_80 / net_revenue_lkr_forecast), avg(net_revenue_lkr_forecast),
                                         max(upper_80 / net_revenue_lkr_forecast) FROM ml.store_revenue_forecast""").fetchone()
    assert lo < 1 < hi and mid > 0


def test_a_model_that_is_not_better_keeps_the_champion(settings, gold, monkeypatch):
    ml.train(settings, gold, END, backtest_weeks=16, fold_weeks=4, calibration_folds=2)
    monkeypatch.setattr(ml, "MIN_WEEKLY_IMPROVEMENT", 0.99)           # impossible bar
    out = ml.train(settings, gold, END + timedelta(days=7), backtest_weeks=16, fold_weeks=4, calibration_folds=2)
    assert not out["promoted"]
    champs = gold.execute("SELECT model_version FROM ml.model_registry WHERE is_champion").fetchall()
    assert champs == [(f"hgb_{END:%Y%m%d}",)]


def test_too_little_history_is_reported_not_fatal(settings, gold):
    gold.execute("DELETE FROM gold.mart_daily_store_kpis WHERE sale_date < '2025-09-01'")
    assert ml.train(settings, gold, END)["trained"] is False
    assert ml.predict(gold, END) == {"forecast_rows": 0, "model_version": None}
