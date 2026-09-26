from datetime import date

import pytest
import requests

from pipeline import extract_api, http


def test_parse_fx_reads_the_currencies():
    d, lkr, inr, eur, gbp = extract_api.parse_fx({"date": "2025-01-02", "usd": {"lkr": 293.1, "inr": 85.7,
                                                                                "eur": 0.96, "gbp": 0.8}})
    assert d == date(2025, 1, 2) and lkr == 293.1 and gbp == 0.8


def test_parse_fx_rejects_implausible_rate():
    with pytest.raises(ValueError):
        extract_api.parse_fx({"date": "2025-01-02", "usd": {"lkr": 2.93, "inr": 1, "eur": 1, "gbp": 1}})


def test_extract_fx_offline_is_idempotent(settings, con):
    assert extract_api.extract_fx(settings, con, date(2025, 1, 10), start=date(2025, 1, 1)) == 10
    assert extract_api.extract_fx(settings, con, date(2025, 1, 10), start=date(2025, 1, 1)) == 0
    lkr = con.execute("SELECT min(usd_lkr), max(usd_lkr) FROM bronze.fx_rates").fetchone()
    assert 250 < lkr[0] <= lkr[1] < 350
    assert (settings.bronze_dir / "api" / "fx" / "2025-01-05.json").exists()


def test_missing_fx_day_is_skipped_not_fatal(settings, con):
    assert extract_api.extract_fx(settings, con, date(2030, 1, 2), start=date(2030, 1, 1)) == 0


def test_extract_weather_offline(settings, con):
    n = extract_api.extract_weather(settings, con, date(2025, 1, 7), start=date(2025, 1, 1))
    assert n == 7 * 10
    assert con.execute("SELECT count(DISTINCT city) FROM bronze.weather_daily").fetchone()[0] == 10


class _Resp:
    def __init__(self, status, payload=None):
        self.status_code, self._payload = status, payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def json(self):
        return self._payload


def test_get_json_falls_back_to_the_next_source(settings, monkeypatch):
    calls = []

    def fake_get(url, **kw):
        calls.append(url)
        return _Resp(404) if "first" in url else _Resp(200, {"ok": True})

    monkeypatch.setattr(http.requests, "get", fake_get)
    assert http.get_json(["https://first", "https://second"], settings) == {"ok": True}
    assert calls == ["https://first", "https://second"]


def test_get_json_retries_then_raises(settings, monkeypatch):
    attempts = []

    def flaky(url, **kw):
        attempts.append(url)
        raise requests.ConnectionError("down")

    monkeypatch.setattr(http.requests, "get", flaky)
    monkeypatch.setattr(http.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError):
        http.get_json(["https://a"], settings, retries=3)
    assert len(attempts) == 3


def test_get_json_not_available_when_every_source_404s(settings, monkeypatch):
    monkeypatch.setattr(http.requests, "get", lambda url, **kw: _Resp(404))
    with pytest.raises(http.NotAvailable):
        http.get_json(["https://a", "https://b"], settings)
