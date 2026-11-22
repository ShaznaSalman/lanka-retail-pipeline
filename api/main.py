"""
Lanka Retail API: read-only access to KPIs, forecasts, models and pipeline health.

Reads the serving snapshot (pipeline/serving.py), never the warehouse, so it keeps answering while the nightly
pipeline runs. Interactive documentation at /docs.

    uvicorn api.main:app --reload            # http://localhost:8000/docs

Set API_KEY to require an `X-API-Key` header on every endpoint except /health.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Iterator
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Annotated, Any

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Path, Query, Security
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse
from fastapi.security import APIKeyHeader
from pydantic import BaseModel

from pipeline.config import get_settings

app = FastAPI(
    title="Lanka Retail API",
    version="1.0.0",
    description=(
        "Read-only API over the Lanka Retail data pipeline: daily store KPIs, monthly P&L, revenue forecasts "
        "(baseline and machine-learning model), model evaluation, data-quality results and pipeline runs.\n\n"
        "Sales data is **simulated**; exchange rates and weather are real. Customer data is only exposed as "
        "aggregated segments."
    ),
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"], allow_headers=["*"])

_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)
StoreId = Annotated[str, Path(pattern=r"^S\d{2}$", examples=["S01"])]


def require_key(key: str | None = Security(_api_key_header)) -> None:
    expected = os.environ.get("API_KEY")
    if expected and not (key and secrets.compare_digest(key, expected)):
        raise HTTPException(status_code=401, detail="missing or invalid X-API-Key")


def db() -> Iterator[duckdb.DuckDBPyConnection]:
    path = get_settings().serving_path
    if not path.exists():
        raise HTTPException(status_code=503, detail="no serving snapshot yet: run the pipeline first")
    con = duckdb.connect(str(path), read_only=True)
    try:
        yield con
    finally:
        con.close()


Db = Annotated[duckdb.DuckDBPyConnection, Depends(db)]


def rows(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> list[dict[str, Any]]:
    cur = con.execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    return [{c: float(v) if isinstance(v, Decimal) else v for c, v in zip(cols, r, strict=True)} for r in cur.fetchall()]


def one(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None) -> dict[str, Any]:
    out = rows(con, sql, params)
    if not out:
        raise HTTPException(status_code=404, detail="not found")
    return out[0]


# ---------------------------------------------------------------- response models (shown in /docs)
class Health(BaseModel):
    status: str
    published_at: datetime
    data_through: date
    champion_model: str | None
    snapshot_age_hours: float


class Store(BaseModel):
    store_id: str
    store_name: str
    city: str
    province: str | None
    latitude: float | None
    longitude: float | None
    size_factor: float
    opened_on: date


class DailyKpi(BaseModel):
    store_id: str
    sale_date: date
    transactions: int
    units: int
    net_revenue_lkr: float
    net_revenue_usd: float
    gross_margin_lkr: float
    gross_margin_pct: float | None
    avg_basket_lkr: float | None
    loyalty_share: float | None
    fx_usd_lkr: float | None
    precipitation_mm: float | None
    rain_band: str | None


class ForecastPoint(BaseModel):
    store_id: str
    forecast_date: date
    method: str
    net_revenue_lkr_forecast: float
    lower_80: float
    upper_80: float
    forecast_origin: date


class Method(StrEnum):
    champion = "champion"
    baseline = "baseline"
    all = "all"


# ---------------------------------------------------------------- endpoints
@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse("/docs")


@app.get("/health", response_model=Health, tags=["meta"])
def health(con: Db) -> dict:
    """Is the data fresh? `stale` when the snapshot is more than 36 hours old."""
    m = one(con, "SELECT * FROM meta")
    age = (datetime.now() - m["published_at"]).total_seconds() / 3600
    return {**m, "status": "ok" if age <= 36 else "stale", "snapshot_age_hours": round(age, 1)}


@app.get("/stores", response_model=list[Store], tags=["stores"], dependencies=[Depends(require_key)])
def list_stores(con: Db) -> list[dict]:
    return rows(con, "SELECT * FROM stores ORDER BY store_id")


@app.get("/stores/{store_id}", response_model=Store, tags=["stores"], dependencies=[Depends(require_key)])
def get_store(store_id: StoreId, con: Db) -> dict:
    return one(con, "SELECT * FROM stores WHERE store_id = ?", [store_id])


@app.get("/stores/{store_id}/kpis", response_model=list[DailyKpi], tags=["kpis"], dependencies=[Depends(require_key)])
def store_kpis(store_id: StoreId, con: Db, start: date | None = None, end: date | None = None) -> list[dict]:
    """Daily KPIs for one store. Defaults to the last 30 days with data. At most 400 days per request."""
    get_store(store_id, con)
    end = end or con.execute("SELECT data_through FROM meta").fetchone()[0]
    start = start or end - timedelta(days=29)
    if start > end or (end - start).days > 400:
        raise HTTPException(status_code=422, detail="start must be before end, at most 400 days apart")
    return rows(
        con,
        "SELECT * FROM daily_store_kpis WHERE store_id = ? AND sale_date BETWEEN ? AND ? ORDER BY sale_date",
        [store_id, start, end],
    )


@app.get("/kpis/daily", response_model=list[DailyKpi], tags=["kpis"], dependencies=[Depends(require_key)])
def daily_kpis(con: Db, day: Annotated[date | None, Query(alias="date")] = None) -> list[dict]:
    """All stores for one business date (default: the latest)."""
    day = day or con.execute("SELECT data_through FROM meta").fetchone()[0]
    return rows(con, "SELECT * FROM daily_store_kpis WHERE sale_date = ? ORDER BY net_revenue_lkr DESC", [day])


@app.get("/kpis/monthly", tags=["kpis"], dependencies=[Depends(require_key)])
def monthly_pnl(con: Db, store_id: Annotated[str | None, Query(pattern=r"^S\d{2}$")] = None) -> list[dict]:
    """Monthly profit and loss per store: revenue, cost of goods, prorated operating costs, operating profit."""
    where, params = ("WHERE store_id = ?", [store_id]) if store_id else ("", [])
    return rows(con, f"SELECT * FROM monthly_pnl {where} ORDER BY month, store_id", params)


@app.get("/forecasts/{store_id}", response_model=list[ForecastPoint], tags=["forecasts"], dependencies=[Depends(require_key)])
def store_forecast(store_id: StoreId, con: Db, method: Method = Method.champion) -> list[dict]:
    """28-day revenue forecast with an 80 % interval. `champion` falls back to the baseline if no model is promoted."""
    get_store(store_id, con)
    champ = con.execute("SELECT champion_model FROM meta").fetchone()[0]
    if method == Method.all:
        cond, params = "", []
    elif method == Method.champion and champ:
        cond, params = "AND method = ?", [champ]
    else:
        cond, params = "AND method = 'weekday_mean_8w'", []
    return rows(
        con,
        f"""SELECT store_id, forecast_date, method, round(net_revenue_lkr_forecast, 2) AS net_revenue_lkr_forecast,
                   round(lower_80, 2) AS lower_80, round(upper_80, 2) AS upper_80, forecast_origin
                         FROM forecasts WHERE store_id = ? {cond} ORDER BY method, forecast_date""",
        [store_id, *params],
    )


@app.get("/models", tags=["models"], dependencies=[Depends(require_key)])
def list_models(con: Db) -> list[dict]:
    """Every trained model with its backtest metrics against the baseline, and whether it was promoted."""
    return rows(con, "SELECT * EXCLUDE (features, params) FROM model_registry ORDER BY trained_at DESC")


@app.get("/models/{model_version}", tags=["models"], dependencies=[Depends(require_key)])
def get_model(model_version: str, con: Db) -> dict:
    """One model: metrics, parameters, results per backtest block, and permutation feature importance."""
    m = one(con, "SELECT * FROM model_registry WHERE model_version = ?", [model_version])
    m["backtest"] = rows(
        con, "SELECT * EXCLUDE (model_version) FROM model_backtest WHERE model_version = ? ORDER BY fold_start", [model_version]
    )
    m["feature_importance"] = rows(
        con,
        """SELECT feature, importance FROM feature_importance WHERE model_version = ?
                                           ORDER BY importance DESC""",
        [model_version],
    )
    return m


@app.get("/insights/weather", tags=["insights"], dependencies=[Depends(require_key)])
def weather_impact(con: Db) -> list[dict]:
    """Store traffic by rain band, relative to each store's normal level for that weekday and month."""
    return rows(con, "SELECT * FROM weather_impact ORDER BY avg_precipitation_mm")


@app.get("/insights/payments", tags=["insights"], dependencies=[Depends(require_key)])
def payment_mix(con: Db) -> list[dict]:
    """Share of receipts by payment method per month, all stores."""
    return rows(
        con,
        """WITH m AS (SELECT month, payment_method, sum(receipts) AS receipts
                                   FROM payment_monthly GROUP BY ALL)
                        SELECT *, receipts / sum(receipts) OVER (PARTITION BY month) AS share
                        FROM m ORDER BY month, payment_method""",
    )


@app.get("/insights/segments", tags=["insights"], dependencies=[Depends(require_key)])
def customer_segments(con: Db) -> list[dict]:
    """Loyalty members by RFM segment (aggregated; no individual customers are exposed)."""
    return rows(
        con,
        """SELECT segment, sum(members) AS members, sum(net_sales_lkr) AS net_sales_lkr,
                               sum(avg_receipts * members) / sum(members) AS avg_receipts
                        FROM customer_segments GROUP BY segment ORDER BY net_sales_lkr DESC""",
    )


@app.get("/quality", tags=["operations"], dependencies=[Depends(require_key)])
def quality(con: Db, days: Annotated[int, Query(ge=1, le=120)] = 7, include_passed: bool = False) -> list[dict]:
    """Data-quality check results for the last `days` business days (by default only warnings and failures)."""
    cond = "" if include_passed else "AND status <> 'pass'"
    return rows(
        con,
        f"""SELECT logical_date, dataset, check_name, severity, status, failed_rows, total_rows, details
                         FROM dq_results WHERE logical_date > (SELECT max(logical_date) FROM dq_results) - ? {cond}
                         ORDER BY logical_date DESC, status, dataset""",
        [days],
    )


@app.get("/pipeline/runs", tags=["operations"], dependencies=[Depends(require_key)])
def pipeline_runs(con: Db, task: str | None = None, limit: Annotated[int, Query(ge=1, le=1000)] = 50) -> list[dict]:
    """Recent task runs with duration, row counts, status and errors."""
    where, params = ("WHERE task = ?", [task]) if task else ("", [])
    return rows(con, f"SELECT * FROM pipeline_runs {where} ORDER BY started_at DESC LIMIT ?", [*params, limit])
