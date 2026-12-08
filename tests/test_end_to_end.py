"""
Runs the whole pipeline offline over eleven days (including dbt), then checks gold against bronze and exercises
the API and every dashboard page against the snapshot the run published.
"""
import os
import shutil
from datetime import date

import pytest

from pipeline import tasks
from pipeline.config import ROOT, Settings
from pipeline.warehouse import connect

pytestmark = pytest.mark.skipif(shutil.which("dbt") is None, reason="dbt is not installed")


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("e2e")
    s = Settings(data_dir=tmp / "data", duckdb_path=tmp / "data" / "warehouse" / "e2e.duckdb", dbt_dir=ROOT / "dbt",
                 fixtures_dir=ROOT / "tests" / "fixtures", offline=True, pii_salt="test-salt", slack_webhook_url=None)
    backfill = tasks.backfill(date(2025, 1, 1), date(2025, 1, 10), "e2e", settings=s)
    day = tasks.run_day(date(2025, 1, 11), "e2e-day", settings=s)
    return s, backfill, day


def test_pipeline_runs_cleanly_and_gold_reconciles(run):
    s, backfill, day = run
    assert backfill["dbt"]["test_failures"] == 0
    assert backfill["post_checks"]["reconcile_bronze_gold"] == "pass"
    assert day["post_checks"] == {"reconcile_bronze_gold": "pass", "freshness": "pass"}
    assert day["train"]["trained"] is False                           # eleven days is too little history
    assert day["serving"]["tables"] >= 15

    with connect(s, read_only=True) as con:
        bronze = con.execute("SELECT count(DISTINCT (transaction_id, line_no)) FROM bronze.sales_lines").fetchone()[0]
        gold = con.execute("SELECT count(*) FROM gold.fct_sales_lines").fetchone()[0]
        assert bronze == gold > 25_000
        # nine stores were open; a store whose file for the last day arrives late is not in gold yet
        assert con.execute("SELECT count(*) FROM gold.mart_daily_store_kpis").fetchone()[0] in (98, 99)
        assert con.execute("SELECT count(*) FROM ml.store_revenue_forecast").fetchone()[0] > 0
        failed = con.execute("SELECT count(*) FROM ops.pipeline_runs WHERE status <> 'success'").fetchone()[0]
        assert failed == 0


def test_serving_snapshot_has_no_customer_level_data(run):
    import duckdb

    with duckdb.connect(str(run[0].serving_path), read_only=True) as con:
        cols = {c for (c,) in con.execute("SELECT column_name FROM information_schema.columns").fetchall()}
    assert not cols & {"customer_id", "email", "email_sha256"}, cols


@pytest.fixture
def serving_env(run, monkeypatch):
    monkeypatch.setenv("SERVING_DB_PATH", str(run[0].serving_path))
    return run[0]


def test_api(serving_env, monkeypatch):
    from fastapi.testclient import TestClient

    from api.main import app

    c = TestClient(app)
    h = c.get("/health").json()
    assert h["status"] == "ok" and h["data_through"] == "2025-01-11" and h["champion_model"] is None
    assert len(c.get("/stores").json()) == 10
    assert c.get("/stores/S99").status_code == 404
    assert c.get("/stores/X1").status_code == 422
    kpis = c.get("/stores/S01/kpis").json()
    assert kpis and all(k["store_id"] == "S01" for k in kpis) and isinstance(kpis[0]["net_revenue_lkr"], float)
    fc = c.get("/forecasts/S01").json()                                 # no champion yet: falls back to the baseline
    assert len(fc) == 28 and {f["method"] for f in fc} == {"weekday_mean_8w"}
    assert c.get("/models").json() == []
    assert c.get("/insights/segments").status_code == 200
    assert c.get("/pipeline/runs?limit=5").status_code == 200
    assert c.get("/stores/S01/kpis?start=2025-01-10&end=2024-01-01").status_code == 422

    monkeypatch.setenv("API_KEY", "secret")
    assert c.get("/stores").status_code == 401
    assert c.get("/stores", headers={"X-API-Key": "secret"}).status_code == 200
    assert c.get("/health").status_code == 200                          # health stays open for monitoring


@pytest.mark.parametrize("page", ["overview", "store_explorer", "customers_payments", "weather", "model_page",
                                  "pipeline_health", "about"])
def test_dashboard_page_renders(serving_env, page, monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("LANKA_DASHBOARD_PAGE", page)
    at = AppTest.from_file(os.path.join(ROOT, "dashboard", "app.py"), default_timeout=120).run()
    assert not at.exception, [e.value for e in at.exception]
