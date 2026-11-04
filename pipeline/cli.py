"""Command line: `lanka-pipeline <command>` or `python -m pipeline <command>`."""
from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date, timedelta

from . import reference, tasks
from .config import get_settings
from .observability import new_run_id
from .warehouse import connect


def _date(s: str) -> date:
    return date.fromisoformat(s)


def status(days: int = 7) -> str:
    """A short health report: freshness, recent runs, failed checks and alerts."""
    s = get_settings()
    lines = [f"Warehouse: {s.duckdb_path}", ""]
    with connect(s, read_only=True) as con:
        def q(sql, params=None):
            try:
                return con.execute(sql, params or []).fetchall()
            except Exception as exc:                                    # e.g. gold not built yet
                return [(f"n/a ({type(exc).__name__})",)]

        lines.append("Freshness")
        for label, sql in [("bronze.sales_lines", "SELECT max(_business_date) FROM bronze.sales_lines"),
                           ("bronze.fx_rates", "SELECT max(rate_date) FROM bronze.fx_rates"),
                           ("bronze.weather_daily", "SELECT max(weather_date) FROM bronze.weather_daily"),
                           ("gold.fct_sales_lines", "SELECT max(sale_date) FROM gold.fct_sales_lines"),
                           ("ml.store_revenue_forecast", "SELECT max(forecast_origin) FROM ml.store_revenue_forecast"),
                           ("ml champion model", "SELECT any_value(model_version) FROM ml.model_registry WHERE is_champion")]:
            lines.append(f"  {label:<28} {q(sql)[0][0]}")
        lines += ["", "Task durations, last runs"]
        for row in q("""SELECT task, count(*), round(avg(duration_s), 2), round(max(duration_s), 2),
                               count(*) FILTER (status = 'failed'), max(started_at)
                        FROM ops.pipeline_runs GROUP BY task ORDER BY max(started_at)"""):
            if len(row) == 6:
                lines.append(f"  {row[0]:<24} runs {row[1]:>5}  avg {row[2]:>7}s  max {row[3]:>7}s  failed {row[4]}  "
                             f"last {row[5]:%Y-%m-%d %H:%M}")
        lines += ["", f"Data-quality results, last {days} business days (non-pass)"]
        for row in q("""SELECT logical_date, dataset, check_name, status, details FROM ops.dq_results
                        WHERE status <> 'pass' AND logical_date > (SELECT max(logical_date) FROM ops.dq_results) - ?
                        ORDER BY logical_date DESC, status, dataset LIMIT 25""", [days]):
            lines.append("  " + " | ".join(str(x) for x in row))
        lines += ["", "Files"]
        for row in q("SELECT source, status, count(*), sum(rows_in_file) FROM ops.file_manifest GROUP BY ALL ORDER BY 1, 2"):
            lines.append("  " + " | ".join(str(x) for x in row))
        lines += ["", "Latest alerts"]
        for row in q("SELECT raised_at, level, title FROM ops.alerts ORDER BY raised_at DESC LIMIT 8"):
            lines.append("  " + " | ".join(str(x) for x in row))
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="lanka-pipeline", description=__doc__)
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run the daily pipeline for one business date (default: yesterday)")
    r.add_argument("--date", type=_date, default=date.today() - timedelta(days=1))
    r.add_argument("--skip-dbt", action="store_true")
    b = sub.add_parser("backfill", help="load a range of business dates, then build the models once")
    b.add_argument("--start", type=_date, required=True)
    b.add_argument("--end", type=_date, default=date.today() - timedelta(days=1))
    st = sub.add_parser("status", help="freshness, run times, data-quality failures and alerts")
    st.add_argument("--days", type=int, default=7)
    d = sub.add_parser("dbt", help="run a dbt command against the warehouse, e.g. `dbt -- test`")
    d.add_argument("dbt_args", nargs=argparse.REMAINDER)
    sub.add_parser("seeds", help="write the reference data (stores, products, ...) as dbt seeds")
    t = sub.add_parser("train", help="retrain the forecasting model now (promoted only if it beats the baseline)")
    t.add_argument("--date", type=_date, default=None, help="last day of data to use (default: latest)")
    sub.add_parser("publish", help="rebuild the read-only serving snapshot for the API and dashboard")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    for noisy in ("urllib3", "requests"):
        logging.getLogger(noisy).setLevel(logging.WARNING)

    if args.cmd == "run":
        out = tasks.run_day(args.date, new_run_id("cli"), skip_dbt=args.skip_dbt)
    elif args.cmd == "backfill":
        if args.end < args.start:
            p.error("--end is before --start")
        out = tasks.backfill(args.start, args.end, new_run_id("backfill"))
    elif args.cmd == "status":
        print(status(args.days))
        return 0
    elif args.cmd == "dbt":
        a = [x for x in args.dbt_args if x != "--"]
        proc = tasks.dbt(a)
        sys.stdout.write(proc.stdout + proc.stderr)
        return proc.returncode
    elif args.cmd in ("train", "publish"):
        with connect(get_settings(), read_only=True) as con:
            latest = con.execute("SELECT max(sale_date) FROM gold.mart_daily_store_kpis").fetchone()[0]
        if args.cmd == "train":
            out = tasks.train_model(args.date or latest, new_run_id("cli"), force=True)
        else:
            out = tasks.publish_serving(latest, new_run_id("cli"))
    else:
        out = [str(x) for x in reference.write_seeds(get_settings().dbt_dir / "seeds")]
    print(json.dumps(out, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
