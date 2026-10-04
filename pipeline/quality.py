"""
Data-quality checks on the loaded data, run after every ingestion and again after dbt.

Row-level rules live in the data contracts and are applied during ingestion (bad rows are quarantined).
The checks here look at whole datasets for one business date: missing stores, rejected files, schema drift,
quarantine and duplicate rates, row counts that jump away from the store's normal level, and the freshness of
the API sources. After dbt they reconcile bronze with gold. Every result is written to ops.dq_results; failures
raise alerts, and a day with no sales at all stops the run.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb

from . import reference
from .alerts import raise_alert
from .config import Settings

log = logging.getLogger(__name__)

QUARANTINE_WARN, QUARANTINE_FAIL = 0.005, 0.02
DUPLICATE_WARN = 0.01
ANOMALY_LOW, ANOMALY_HIGH = 0.5, 1.8


class DataQualityError(RuntimeError):
    """A blocking check failed: downstream steps must not run on this data."""


@dataclass
class Check:
    dataset: str
    name: str
    severity: str             # error | warn
    status: str               # pass | warn | fail
    failed_rows: int | None = None
    total_rows: int | None = None
    details: str = ""
    blocking: bool = False


def _ratio_status(ratio: float, warn: float, fail: float | None, severity: str) -> str:
    if fail is not None and ratio > fail:
        return "fail"
    return "warn" if ratio > warn else "pass"


def check_ingestion(con: duckdb.DuckDBPyConnection, day: date) -> list[Check]:
    out: list[Check] = []
    expected = set(reference.expected_stores(day))

    # files ------------------------------------------------------------------------------------------------
    rejected = con.execute("""SELECT file_name, schema_notes FROM ops.file_manifest
                              WHERE drop_date = ? AND status = 'rejected'""", [day]).fetchall()
    out.append(Check("landing", "files_rejected", "error", "fail" if rejected else "pass", len(rejected), None,
                     "; ".join(f"{f}: {n}" for f, n in rejected)))
    drift = con.execute("""SELECT file_name, schema_notes FROM ops.file_manifest
                           WHERE drop_date = ? AND status = 'loaded' AND schema_notes IS NOT NULL""", [day]).fetchall()
    out.append(Check("landing", "schema_drift_handled", "warn", "warn" if drift else "pass", len(drift), None,
                     "; ".join(sorted({n for _, n in drift}))))

    # completeness ---------------------------------------------------------------------------------------------
    for d, severity, label in ((day, "warn", "stores_reported_today"), (day - timedelta(days=1), "error",
                                                                       "stores_reported_after_late_window")):
        exp = set(reference.expected_stores(d))
        got = {r[0] for r in con.execute("""SELECT DISTINCT store_id FROM ops.file_manifest
                       WHERE source = 'sales_lines' AND status = 'loaded' AND business_date = ?""", [d]).fetchall()}
        missing = sorted(exp - got)
        status = "pass" if not missing else ("warn" if severity == "warn" else "fail")
        if d < date(2025, 1, 1):
            status, missing = "pass", []
        out.append(Check("sales_lines", label, severity, status, len(missing), len(exp),
                         f"{d}: missing {', '.join(missing)}" if missing else f"{d}: all {len(exp)} stores"))

    # volumes -----------------------------------------------------------------------------------------------
    good, bad = con.execute("""SELECT (SELECT count(*) FROM bronze.sales_lines WHERE _business_date = ?),
                                      (SELECT count(*) FROM bronze.sales_quarantine WHERE _business_date = ?)""",
                            [day, day]).fetchone()
    total = good + bad
    out.append(Check("sales_lines", "has_rows", "error", "pass" if total or not expected else "fail", None, total,
                     "no sales rows loaded for the day" if not total and expected else "", blocking=True))
    if total:
        out.append(Check("sales_lines", "quarantine_rate", "error",
                         _ratio_status(bad / total, QUARANTINE_WARN, QUARANTINE_FAIL, "error"), bad, total,
                         f"{bad / total:.2%} of rows quarantined"))
        issues = con.execute("""SELECT _dq_issue, count(*) FROM bronze.sales_quarantine WHERE _business_date = ?
                                GROUP BY 1 ORDER BY 2 DESC""", [day]).fetchall()
        if issues:
            out[-1].details += " (" + ", ".join(f"{i}: {n}" for i, n in issues) + ")"
        dup = con.execute("""SELECT count(*) - count(DISTINCT (transaction_id, line_no)) FROM bronze.sales_lines
                             WHERE _business_date = ?""", [day]).fetchone()[0]
        out.append(Check("sales_lines", "duplicate_rate", "warn", _ratio_status(dup / good, DUPLICATE_WARN, None, "warn")
                         if good else "pass", dup, good, "duplicates are removed in silver"))

    # row-count anomaly per store against its trailing 28-day median ------------------------------------------
    rows = con.execute("""
        WITH daily AS (
            SELECT store_id, _business_date AS d, count(*) AS n FROM bronze.sales_lines
            WHERE _business_date BETWEEN ? AND ? GROUP BY ALL),
        hist AS (SELECT store_id, median(n) AS med, count(*) AS days FROM daily WHERE d < ? GROUP BY ALL)
        SELECT t.store_id, t.n, h.med FROM daily t JOIN hist h USING (store_id)
        WHERE t.d = ? AND h.days >= 7 AND (t.n < ? * h.med OR t.n > ? * h.med)""",
                       [day - timedelta(days=28), day, day, day, ANOMALY_LOW, ANOMALY_HIGH]).fetchall()
    out.append(Check("sales_lines", "row_count_anomaly", "warn", "warn" if rows else "pass", len(rows), None,
                     "; ".join(f"{s}: {n} rows vs median {m:.0f}" for s, n, m in rows)))

    # API sources -----------------------------------------------------------------------------------------------
    fx_last = con.execute("SELECT max(rate_date) FROM bronze.fx_rates WHERE rate_date <= ?", [day]).fetchone()[0]
    lag = (day - fx_last).days if fx_last else None
    out.append(Check("fx_rates", "freshness", "warn", "pass" if lag is not None and lag <= 3 else "warn", None, None,
                     f"latest rate {fx_last} ({lag} days old)" if fx_last else "no rates"))
    cities = con.execute("""SELECT count(DISTINCT city) FROM bronze.weather_daily
                            WHERE weather_date = ? AND precipitation_mm IS NOT NULL""", [day]).fetchone()[0]
    out.append(Check("weather_daily", "complete_for_day", "warn", "pass" if cities == len(reference.CITIES) else "warn",
                     len(reference.CITIES) - cities, len(reference.CITIES), f"{cities} of {len(reference.CITIES)} cities"))
    return out


def check_gold(con: duckdb.DuckDBPyConnection, day: date) -> list[Check]:
    """Reconcile gold with bronze after dbt has run."""
    out = []
    try:
        bronze, gold = con.execute("""
            SELECT (SELECT count(DISTINCT (transaction_id, line_no)) FROM bronze.sales_lines WHERE _business_date = ?),
                   (SELECT count(*) FROM gold.fct_sales_lines WHERE sale_date = ?)""", [day, day]).fetchone()
    except duckdb.CatalogException as exc:
        return [Check("gold", "reconcile_bronze_gold", "error", "fail", None, None, str(exc))]
    out.append(Check("fct_sales_lines", "reconcile_bronze_gold", "error", "pass" if bronze == gold else "fail",
                     abs(bronze - gold), bronze, f"bronze unique lines {bronze}, gold lines {gold}"))
    latest = con.execute("SELECT max(sale_date) FROM gold.fct_sales_lines").fetchone()[0]
    out.append(Check("fct_sales_lines", "freshness", "error", "pass" if latest and latest >= day else "fail", None,
                     None, f"latest sale_date {latest}"))
    return out


def record(settings: Settings, con: duckdb.DuckDBPyConnection, run_id: str, day: date, checks: list[Check],
           stage: str) -> list[Check]:
    now = datetime.now()
    con.executemany("INSERT INTO ops.dq_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [(run_id, now, c.dataset, c.name, c.severity, c.status, c.failed_rows, c.total_rows,
                      c.details or None, day) for c in checks])
    failed = [c for c in checks if c.status == "fail"]
    warned = [c for c in checks if c.status == "warn" and c.name != "schema_drift_handled"]
    for c in failed:
        raise_alert(settings, con, run_id, "critical", f"{day} {stage}: {c.dataset}.{c.name} failed", c.details)
    if warned:
        raise_alert(settings, con, run_id, "warning", f"{day} {stage}: {len(warned)} warning(s)",
                    "\n".join(f"{c.dataset}.{c.name}: {c.details}" for c in warned))
    blocking = [c for c in failed if c.blocking]
    if blocking:
        raise DataQualityError("; ".join(f"{c.dataset}.{c.name}: {c.details}" for c in blocking))
    return checks


def record_dbt_results(con: duckdb.DuckDBPyConnection, run_id: str, day: date | None, target_dir: Path) -> tuple[int, int]:
    """Copy dbt test results from run_results.json into ops.dq_results, so every check is in one place."""
    path = target_dir / "run_results.json"
    if not path.exists():
        return 0, 0
    results = json.loads(path.read_text(encoding="utf-8"))["results"]
    rows, failures = [], 0
    for r in results:
        uid = r["unique_id"]
        if not uid.startswith("test."):
            continue
        status = {"pass": "pass", "warn": "warn", "fail": "fail", "error": "fail"}.get(r["status"], r["status"])
        failures += status == "fail"
        rows.append((run_id, datetime.now(), "dbt", uid.split(".")[2],
                     "warn" if r["status"] == "warn" else "error", status, r.get("failures"), None,
                     (r.get("message") or "")[:500] or None, day))
    if rows:
        con.executemany("INSERT INTO ops.dq_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    return len(rows), failures
