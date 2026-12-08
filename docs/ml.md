# Forecasting model

Code: [`pipeline/ml.py`](../pipeline/ml.py) (model), [`pipeline/forecast.py`](../pipeline/forecast.py) (baseline).
Tests: [`tests/test_ml.py`](../tests/test_ml.py).

## The question

At the end of a business day, forecast each store's net revenue for each of the next 28 days, with an honest
range. Store managers use it to plan staff and stock; the weekly totals matter more than any single day.

## Baseline

For each store and weekday, the average revenue of the last 8 weeks. It is simple, hard to break and surprisingly
good. Any model has to beat it to be used.

## Model

| | |
|---|---|
| Algorithm | scikit-learn `HistGradientBoostingRegressor`, absolute-error (median) loss, 300 trees, learning rate 0.05 |
| Target | `log(revenue / the store's last-28-day average)`: one model for large and small stores, robust to growth |
| Training rows | One per (forecast origin, store, days ahead), with weekly origins over the whole history: 24,704 rows |

### Features (all known at the forecast origin)

| Feature | Why |
|---|---|
| Days ahead (1–28), day of week, month, day of month | Calendar patterns |
| Weekend, New Year season (12–15 April), December | Known retail peaks |
| Weekday average of the last 8 weeks ÷ last 28 days | What the baseline knows |
| Last 7 days ÷ last 28, last 56 ÷ last 28 | Recent momentum |
| Same week last year ÷ the 4 weeks before it last year | Seasonality the 8-week window cannot see |
| Store size, store age, store | Store-specific levels and the ramp-up of a new store |

**No leakage:** every feature is computed from revenue on or before the origin. A test changes every value after
an origin and checks that the features for that origin do not move.

Weather is not a feature, although rain drives much of the daily swing: rain 28 days ahead is unknown, and a
backtest that used the actual rain would flatter the model. A real deployment could add the weather *forecast*
for the first days of the horizon, once archived forecasts exist to backtest it fairly.

## Evaluation: rolling-origin backtest

A single train/test split over the last few months would say little about April or December. Instead:

1. Take the last 52 weekly origins and split them into 13 blocks of 4 weeks.
2. For each block, train a fresh model only on rows whose target date is before the block starts, then forecast
   the block 28 days ahead.
3. Score the model and the baseline on exactly the same rows.

Results on the full run (data up to 9 December 2026):

| Block starting | Model MAPE | Baseline MAPE |
|---|---:|---:|
| 2025-11-19 | 27.2 % | 26.9 % |
| 2025-12-17 | 32.5 % | 22.7 % |
| 2026-01-14 | 14.6 % | 23.0 % |
| 2026-02-11 | 14.0 % | 14.5 % |
| 2026-03-11 | 13.5 % | 20.1 % |
| 2026-04-08 | 15.3 % | 20.2 % |
| 2026-05-06 | 13.7 % | 22.0 % |
| 2026-06-03 | 12.7 % | 16.3 % |
| 2026-07-01 | 13.2 % | 13.0 % |
| 2026-07-29 | 11.9 % | 12.0 % |
| 2026-08-26 | 14.6 % | 15.9 % |
| 2026-09-23 | 18.9 % | 20.4 % |
| 2026-10-21 | 16.9 % | 17.4 % |
| **All blocks, daily** | **16.9 %** | **18.8 %** |
| **All blocks, weekly totals** | **10.2 %** | **13.1 %** |

How to read it:

* The model is clearly better around seasonal changes (January, March to June 2026), because by then it has a
  year of history and the "same week last year" feature tells it a peak is coming.
* In the December 2025 block it is clearly worse: there was no previous December in the data, so it had nothing
  to learn the peak from, while the baseline's recent weeks already included early December.
* In steady months (July, August) the two are about equal. Most of the remaining daily error is noise the
  simulation puts in on purpose: basket sizes and, above all, rain.

## Promotion rule

A newly trained model becomes the **champion** (the one whose forecasts are served) only if both hold:

* daily MAPE lower than the baseline's, and
* weekly-total MAPE at least 10 % lower (relative) than the baseline's.

Otherwise the previous champion keeps serving; if there has never been one, the API and dashboard serve the
baseline. A model that is not promoted raises a warning alert, so someone looks at why.

The model is retrained every 7 days (`train_model` task; `lanka-pipeline train` forces it). Training, including the
13-block backtest and the final fit, takes about 30 seconds on the full history.

## Uncertainty

The 80 % interval comes from the backtest's own errors: the 10th and 90th percentiles of
`log(actual / forecast)`. To check that it is honest, it is calibrated on the first 9 blocks and tested on the
last 4, which it has not seen: **85 %** of actual values fell inside (the target is 80 %, so it is slightly wide).

## Model registry

Every training run is recorded, promoted or not:

| Table | Contents |
|---|---|
| `ml.model_registry` | version, training date and rows, backtest period, daily and weekly MAPE for model and baseline, bias, interval coverage, promoted / champion, parameters, feature list, path of the saved model |
| `ml.model_backtest` | MAPE of model and baseline per backtest block |
| `ml.feature_importance` | permutation importance on the last block (increase in error when a feature is shuffled) |
| `ml.store_revenue_forecast` | forecasts per origin, store, date and method (baseline and model), with the 80 % interval |

The fitted model is saved with joblib in `data/models/<version>.joblib`.

## Limits

* The sales are simulated, so the numbers show that the method works and is evaluated fairly, not what a real
  chain would see.
* Permutation importance is measured on the last block only (October–November), so it under-rates the seasonal
  features that matter most in April and December.
* A model per store or per category, holiday calendars beyond New Year, and weather forecasts are the obvious next
  steps.
