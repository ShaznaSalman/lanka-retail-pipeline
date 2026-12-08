# REST API

Code: [`api/main.py`](../api/main.py). Tests: `test_api` in [`tests/test_end_to_end.py`](../tests/test_end_to_end.py).

```bash
uvicorn api.main:app --reload          # http://localhost:8000/docs  (interactive OpenAPI documentation)
```

or `docker compose up api`.

## Design

* **Read-only, from the serving snapshot.** The API never opens the warehouse. At the end of every run the
  pipeline writes a small DuckDB file with the tables the apps need (`pipeline/serving.py`) and swaps it in
  atomically. DuckDB allows only one writer, so reading the warehouse directly would lock the API out during the
  nightly run; with the snapshot it keeps answering, with yesterday's data until the new snapshot is in place.
* **No personal data.** The snapshot holds aggregates only. Customers appear as segment totals; no customer id or
  hash leaves the warehouse.
* **Typed and validated.** Store ids are checked against `S\d{2}`, dates are parsed, date ranges are limited to
  400 days, and the main responses have Pydantic models, so `/docs` shows their exact shape.
* **Optional API key.** With `API_KEY` set, every endpoint except `/health` requires an `X-API-Key` header
  (compared in constant time). `/health` stays open for monitoring.

## Endpoints

| Method and path | Returns |
|---|---|
| `GET /health` | `ok` or `stale` (snapshot older than 36 hours), last data date, champion model |
| `GET /stores` | All stores: name, city, province, coordinates, size, opening date |
| `GET /stores/{store_id}` | One store |
| `GET /stores/{store_id}/kpis?start=&end=` | Daily KPIs for one store (default: last 30 days) |
| `GET /kpis/daily?date=` | All stores for one day (default: latest) |
| `GET /kpis/monthly?store_id=` | Monthly P&L |
| `GET /forecasts/{store_id}?method=champion\|baseline\|all` | 28-day forecast with 80 % interval; `champion` falls back to the baseline if no model is promoted |
| `GET /models` | All model versions with backtest metrics |
| `GET /models/{model_version}` | One model: metrics, parameters, per-block backtest, feature importance |
| `GET /insights/weather` | Traffic by rain band |
| `GET /insights/payments` | Payment-method share per month |
| `GET /insights/segments` | Loyalty members by RFM segment (aggregated) |
| `GET /quality?days=7&include_passed=false` | Data-quality check results |
| `GET /pipeline/runs?task=&limit=50` | Recent task runs |

Errors: `404` unknown store or model, `422` invalid input, `401` missing or wrong API key, `503` no snapshot yet.

## Examples

```bash
curl -s localhost:8000/health
# {"status":"ok","published_at":"2026-12-10T18:56:36.009745","data_through":"2026-12-09",
#  "champion_model":"hgb_20261209","snapshot_age_hours":0.3}

curl -s "localhost:8000/forecasts/S01"
# [{"store_id":"S01","forecast_date":"2026-12-10","method":"hgb_20261209","net_revenue_lkr_forecast":813530.58,
#   "lower_80":618182.14,"upper_80":1037972.23,"forecast_origin":"2026-12-09"}, ... 28 days]

curl -s -H "X-API-Key: $API_KEY" "localhost:8000/stores/S03/kpis?start=2026-12-01&end=2026-12-07"
```

```python
import requests
kpis = requests.get("http://localhost:8000/kpis/daily", params={"date": "2026-12-09"}).json()
best = max(kpis, key=lambda k: k["net_revenue_lkr"])
```
