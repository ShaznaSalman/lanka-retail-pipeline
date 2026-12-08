# Dashboard

Code: [`dashboard/app.py`](../dashboard/app.py). Tests: every page is rendered by `test_dashboard_page_renders` in
[`tests/test_end_to_end.py`](../tests/test_end_to_end.py).

```bash
streamlit run dashboard/app.py         # http://localhost:8501
```

or `docker compose up dashboard`.

## Pages

| Page | For | Shows |
|---|---|---|
| **Overview** | Management | Revenue (LKR and USD), receipts, basket and margin over the last 28 days against the 28 before; daily revenue trend; revenue by store; monthly operating profit |
| **Store explorer** | Store managers | One store: last 90 days and the next 28 (model forecast with 80 % band, baseline for comparison); traffic by hour and weekday; sales by category |
| **Customers and payments** | Marketing | Payment-method mix over time (cash giving way to LankaQR); loyalty segments by members and lifetime sales |
| **Rain and footfall** | Operations | Store traffic by rain band against each store's normal level |
| **Forecast model** | Data team | Champion model's backtest against the baseline, block by block; feature importance; promotion rule; all versions |
| **Pipeline health** | Data team | Freshness, files loaded and rejected, rows quarantined and why, dbt tests, task run times, recent warnings and alerts |
| **About** | Everyone | What is simulated and what is real |

![Pipeline health page](images/dashboard-health.png)

![Forecast model page](images/dashboard-model.png)

## Data

The dashboard reads the same read-only serving snapshot as the API (`SERVING_DB_PATH`, default
`data/serving/lanka_retail_serving.duckdb`). Queries are cached and the cache key includes the file's modification
time, so a new snapshot shows up on the next page load without a restart.

If there is no snapshot, it reads `dashboard/demo/lanka_retail_serving.duckdb`, a 5.5 MB snapshot of the full run
committed to the repository. It contains only aggregates, the same as the API.

## Design

* **One job per chart.** Trends are lines, comparisons are sorted bars, shares are stacked areas, and the
  hour-by-weekday traffic is a heatmap on a single-hue scale.
* **Colour carries meaning, consistently.** A fixed categorical order (blue, orange, aqua, yellow, magenta), with
  "Actual" always blue and "Model forecast" always orange. The palette was checked with a colour-vision-deficiency
  validator against the exact background used (#191919): every adjacent pair stays distinguishable under protanopia,
  deuteranopia and tritanopia, and every colour has at least 3:1 contrast with the background.
* **Never colour alone.** Every multi-series chart has a legend, status in tables uses an icon and a word
  ("⚠ warning"), every chart has a hover tooltip, and every page has a "Show the data" table.
* **Honest framing.** Simulated data is labelled where it matters; the forecast page shows the block where the
  model lost to the baseline.
* **Graceful with little data.** With less than two months of history the comparisons are hidden instead of
  showing a division by zero, and the model page explains that a model needs about 18 months.

## Hosting on Streamlit Community Cloud (free)

1. Push the repository to GitHub.
2. At <https://share.streamlit.io>, choose **Create app**, select the repository, branch `main` and main file
   `dashboard/app.py`.
3. Deploy. Streamlit installs `dashboard/requirements.txt`, and the app runs on the bundled demo snapshot.

To refresh the hosted data, replace `dashboard/demo/lanka_retail_serving.duckdb` with a newer
`data/serving/lanka_retail_serving.duckdb` and push.
