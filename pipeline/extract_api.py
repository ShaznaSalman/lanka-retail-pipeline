"""
Extract from public APIs (no keys needed):
  - daily USD exchange rates incl. LKR   (fawazahmed0 currency-api, via jsDelivr with a Cloudflare fallback)
  - daily weather per store city         (Open-Meteo: archive API for history, forecast API for the last days)
Raw responses are kept in the lake (bronze) and parsed rows are upserted into the warehouse.
"""
from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta

import duckdb

from . import reference
from .config import Settings
from .http import NotAvailable, get_json, read_fixture

log = logging.getLogger(__name__)
FX_CURRENCIES = ("lkr", "inr", "eur", "gbp")
WEATHER_VARS = "temperature_2m_max,temperature_2m_min,precipitation_sum,precipitation_hours"
ARCHIVE_LAG_DAYS = 6          # the archive API is complete up to roughly 5 days ago


def _keep_raw(settings: Settings, kind: str, name: str, payload: dict) -> None:
    p = settings.bronze_dir / "api" / kind / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(payload), encoding="utf-8")


# ---------------------------------------------------------------- FX
def fetch_fx(settings: Settings, day: date) -> dict:
    d = day.isoformat()
    if settings.offline:
        return read_fixture(settings, "fx", f"{d}.json")
    return get_json([f"https://cdn.jsdelivr.net/npm/@fawazahmed0/currency-api@{d}/v1/currencies/usd.json",
                     f"https://{d}.currency-api.pages.dev/v1/currencies/usd.json"], settings)


def parse_fx(payload: dict) -> tuple:
    rates = payload["usd"]
    values = [float(rates[c]) for c in FX_CURRENCIES]
    if not 100 < values[0] < 1000:
        raise ValueError(f"implausible USD/LKR rate {values[0]}")
    return (date.fromisoformat(payload["date"]), *values)


def extract_fx(settings: Settings, con: duckdb.DuckDBPyConnection, end: date, lookback_days: int = 3,
               start: date | None = None) -> int:
    """Fetch rates for dates in [start or end-lookback, end] that are not stored yet. Returns rows written."""
    start = start or end - timedelta(days=lookback_days)
    have = {r[0] for r in con.execute("SELECT rate_date FROM bronze.fx_rates WHERE rate_date BETWEEN ? AND ?",
                                       [start, end]).fetchall()}
    written, day = 0, start
    while day <= end:
        if day not in have:
            try:
                payload = fetch_fx(settings, day)
                row = parse_fx(payload)
                _keep_raw(settings, "fx", f"{day.isoformat()}.json", payload)
                # the API labels each file with its own date; store it under the date we asked for
                con.execute("INSERT OR REPLACE INTO bronze.fx_rates VALUES (?, ?, ?, ?, ?, ?, ?)",
                            [day, *row[1:], "currency-api", datetime.now()])
                written += 1
            except NotAvailable:
                log.warning("FX for %s not published yet; silver will carry the last known rate forward", day)
        day += timedelta(days=1)
    return written


# ---------------------------------------------------------------- weather
def fetch_weather(settings: Settings, city: reference.City, start: date, end: date, today: date | None = None) -> dict:
    if settings.offline:
        payload = read_fixture(settings, "weather", f"{city.name.lower().replace(' ', '_')}.json")
        keep = [i for i, t in enumerate(payload["daily"]["time"]) if start.isoformat() <= t <= end.isoformat()]
        payload = {**payload, "daily": {k: [v[i] for i in keep] for k, v in payload["daily"].items()}}
        return payload
    today = today or date.today()
    params = {"latitude": city.lat, "longitude": city.lon, "daily": WEATHER_VARS, "timezone": "Asia/Colombo"}
    if end <= today - timedelta(days=ARCHIVE_LAG_DAYS):
        params |= {"start_date": start.isoformat(), "end_date": end.isoformat()}
        return get_json(["https://archive-api.open-meteo.com/v1/archive"], settings, params)
    params |= {"past_days": min(92, (today - start).days + 1), "forecast_days": 1}
    return get_json(["https://api.open-meteo.com/v1/forecast"], settings, params)


def parse_weather(city: str, payload: dict, start: date, end: date) -> list[tuple]:
    d = payload["daily"]
    rows = []
    for i, t in enumerate(d["time"]):
        day = date.fromisoformat(t)
        if start <= day <= end and d["temperature_2m_max"][i] is not None:
            rows.append((city, day, d["temperature_2m_max"][i], d["temperature_2m_min"][i],
                         d["precipitation_sum"][i], d["precipitation_hours"][i]))
    return rows


def extract_weather(settings: Settings, con: duckdb.DuckDBPyConnection, end: date, lookback_days: int = 7,
                    start: date | None = None, today: date | None = None) -> int:
    """Upsert weather for every store city over [start or end-lookback, end], in calls of up to 92 days."""
    start = start or end - timedelta(days=lookback_days)
    written = 0
    for city in reference.CITIES:
        a = start
        while a <= end:
            b = min(end, a + timedelta(days=91))
            payload = fetch_weather(settings, city, a, b, today)
            rows = parse_weather(city.name, payload, a, b)
            _keep_raw(settings, "weather", f"{city.name.lower().replace(' ', '_')}_{a}_{b}.json", payload)
            now = datetime.now()
            con.executemany("INSERT OR REPLACE INTO bronze.weather_daily VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                            [(*r, "open-meteo", now) for r in rows])
            written += len(rows)
            a = b + timedelta(days=1)
    return written
