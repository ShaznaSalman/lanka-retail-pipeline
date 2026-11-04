"""
The pipeline's steps. Airflow and the command line call the same functions, so a run behaves the same everywhere.

Each step opens its own warehouse connection and closes it before returning: DuckDB allows one writer at a time,
and dbt needs the file when its step runs.
"""
from __future__ import annotations

import logging
import os
import subprocess
from datetime import date, timedelta

from . import extract_api, forecast, ingest, ml, quality, reference, serving, simulator
from .config import Settings, get_settings
from .observability import track
from .warehouse import connect

log = logging.getLogger(__name__)


def extract_apis(day: date, run_id: str, start: date | None = None, settings: Settings | None = None) -> dict:
    """FX rates and weather up to `day` (with a short look-back that picks up late publications)."""
    s = settings or get_settings()
    with connect(s) as con, track(con, run_id, "extract_apis", day) as st:
        fx = extract_api.extract_fx(s, con, day, start=start)
        wx = extract_api.extract_weather(s, con, day, start=start)
        st["rows_out"] = fx + wx
        return {"fx_rows": fx, "weather_rows": wx}


def simulate_store_exports(day: date, run_id: str, settings: Settings | None = None) -> dict:
    """Stand-in for the stores' nightly SFTP upload: writes the day's files into the landing zone."""
    s = settings or get_settings()
    with connect(s) as con, track(con, run_id, "simulate_store_exports", day) as st:
        out = simulator.simulate_drop(s, con, day)
        st["rows_out"] = out["sales_lines"] + out["customers"]
        return out


def ingest_files(day: date, run_id: str, settings: Settings | None = None) -> dict:
    s = settings or get_settings()
    with connect(s) as con, track(con, run_id, "ingest_files", day) as st:
        results = ingest.ingest_landing(s, con, run_id)
        purged = ingest.purge_landing(s, day)
        st["rows_in"] = sum(r.rows for r in results)
        st["rows_out"] = st["rows_in"] - sum(r.quarantined for r in results)
        return {"files": len(results), "rejected": sum(r.status == "rejected" for r in results),
                "rows": st["rows_in"], "quarantined": sum(r.quarantined for r in results), "landing_purged": purged}


def validate(day: date, run_id: str, settings: Settings | None = None) -> dict:
    s = settings or get_settings()
    with connect(s) as con, track(con, run_id, "validate", day) as st:
        checks = quality.record(s, con, run_id, day, quality.check_ingestion(con, day), "ingestion checks")
        st["rows_in"] = len(checks)
        return {c.status: sum(x.status == c.status for x in checks) for c in checks}


def dbt(args: list[str], settings: Settings | None = None) -> subprocess.CompletedProcess:
    s = settings or get_settings()
    reference.write_seeds(s.dbt_dir / "seeds")
    env = {**os.environ, "DUCKDB_PATH": str(s.duckdb_path), "DBT_PROFILES_DIR": str(s.dbt_dir)}
    cmd = [s.dbt_bin, *args, "--project-dir", str(s.dbt_dir)]
    log.info("running %s", " ".join(cmd))
    return subprocess.run(cmd, env=env, cwd=s.dbt_dir, text=True, capture_output=True)


def dbt_build(day: date | None, run_id: str, full_refresh: bool = False, settings: Settings | None = None) -> dict:
    """Seeds, silver and gold models and all their tests, in dependency order."""
    s = settings or get_settings()
    args = ["build"] + (["--full-refresh"] if full_refresh else [])
    with connect(s) as con:
        con.execute("INSERT INTO ops.pipeline_runs (run_id, task, logical_date, started_at, status) "
                    "VALUES (?, 'dbt_build', ?, now(), 'running')", [run_id, day])
    proc = dbt(args, s)
    tail = "\n".join(proc.stdout.splitlines()[-25:])
    log.info("dbt output:\n%s", tail)
    with connect(s) as con:
        tests, failures = quality.record_dbt_results(con, run_id, day, s.dbt_dir / "target")
        con.execute("""UPDATE ops.pipeline_runs SET finished_at = now(), status = ?, rows_in = ?, rows_out = ?,
                       error = ?, duration_s = epoch(now() - started_at)
                       WHERE run_id = ? AND task = 'dbt_build' AND status = 'running'""",
                    ["success" if proc.returncode == 0 else "failed", tests, tests - failures,
                     None if proc.returncode == 0 else (tail + proc.stderr)[-2000:], run_id])
        if proc.returncode != 0:
            from .alerts import raise_alert
            raise_alert(s, con, run_id, "critical", f"{day} dbt build failed", tail[-1500:])
    if proc.returncode != 0:
        raise RuntimeError(f"dbt build failed:\n{tail}\n{proc.stderr}")
    return {"tests": tests, "test_failures": failures}


def post_load_checks(day: date, run_id: str, settings: Settings | None = None) -> dict:
    s = settings or get_settings()
    with connect(s) as con, track(con, run_id, "post_load_checks", day):
        checks = quality.record(s, con, run_id, day, quality.check_gold(con, day), "gold checks")
        return {c.name: c.status for c in checks}


def train_model(day: date, run_id: str, force: bool = False, settings: Settings | None = None) -> dict:
    """Retrain the forecasting model weekly; it replaces the champion only if it beats the baseline."""
    s = settings or get_settings()
    with connect(s) as con, track(con, run_id, "train_model", day):
        if not force and not ml.needs_training(con, day):
            return {"trained": False, "reason": "trained in the last 7 days"}
        out = ml.train(s, con, day)
        if out.get("trained") and not out["promoted"]:
            from .alerts import raise_alert
            raise_alert(s, con, run_id, "warning", f"{day} model {out['model_version']} not promoted",
                        f"daily MAPE {out['mape']:.3f} vs baseline {out['baseline_mape']:.3f}; "
                        f"weekly {out['weekly_mape']:.3f} vs {out['baseline_weekly_mape']:.3f}. The champion stays.")
        return out


def forecast_revenue(day: date, run_id: str, settings: Settings | None = None) -> dict:
    """Baseline forecast and backtest, plus the champion model's forecast if there is one."""
    s = settings or get_settings()
    with connect(s) as con, track(con, run_id, "forecast_revenue", day) as st:
        out = forecast.run(con, day)
        out["model"] = ml.predict(con, day)
        st["rows_out"] = out["forecast_rows"] + out["model"]["forecast_rows"]
        return out


def publish_serving(day: date, run_id: str, settings: Settings | None = None) -> dict:
    """Swap in a fresh read-only snapshot for the API and dashboard."""
    s = settings or get_settings()
    with connect(s) as con, track(con, run_id, "publish_serving", day) as st:
        out = serving.publish(s, con)
        st["rows_out"] = out["rows"]
        return out


def run_day(day: date, run_id: str, skip_dbt: bool = False, settings: Settings | None = None) -> dict:
    """The whole daily pipeline for one business date, as the Airflow DAG runs it."""
    s = settings or get_settings()
    out = {"extract": extract_apis(day, run_id, settings=s), "simulate": simulate_store_exports(day, run_id, s),
           "ingest": ingest_files(day, run_id, s), "validate": validate(day, run_id, s)}
    if not skip_dbt:
        out["dbt"] = dbt_build(day, run_id, settings=s)
        out["post_checks"] = post_load_checks(day, run_id, s)
        out["train"] = train_model(day, run_id, settings=s)
        out["forecast"] = forecast_revenue(day, run_id, s)
        out["serving"] = publish_serving(day, run_id, s)
    return out


def backfill(start: date, end: date, run_id: str, settings: Settings | None = None) -> dict:
    """Load a date range: APIs in bulk, then each day's files and checks, then one dbt build at the end."""
    s = settings or get_settings()
    extract_apis(end, run_id, start=start - timedelta(days=1), settings=s)
    day, days = start, 0
    while day <= end:
        simulate_store_exports(day, run_id, s)
        ingest_files(day, run_id, s)
        validate(day, run_id, s)
        day += timedelta(days=1)
        days += 1
    out = {"days": days, "dbt": dbt_build(end, run_id, settings=s)}
    out["post_checks"] = post_load_checks(end, run_id, s)
    out["train"] = train_model(end, run_id, force=True, settings=s)
    out["forecast"] = forecast_revenue(end, run_id, s)
    out["serving"] = publish_serving(end, run_id, s)
    return out
