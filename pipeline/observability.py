"""Run tracking: every pipeline step records its start, end, duration, row counts and any error in ops.pipeline_runs."""
from __future__ import annotations

import contextlib
import logging
import time
import uuid
from collections.abc import Iterator
from datetime import date, datetime

import duckdb

log = logging.getLogger(__name__)


def new_run_id(prefix: str = "manual") -> str:
    return f"{prefix}__{datetime.now():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"


@contextlib.contextmanager
def track(con: duckdb.DuckDBPyConnection, run_id: str, task: str, logical_date: date | None) -> Iterator[dict]:
    """Record a task in ops.pipeline_runs. Put rows_in / rows_out in the yielded dict to log volumes."""
    stats: dict = {}
    started = datetime.now()
    t0 = time.perf_counter()
    con.execute("INSERT INTO ops.pipeline_runs (run_id, task, logical_date, started_at, status) VALUES (?, ?, ?, ?, ?)",
                [run_id, task, logical_date, started, "running"])
    status, error = "success", None
    try:
        yield stats
    except Exception as exc:
        status, error = "failed", f"{type(exc).__name__}: {exc}"[:2000]
        raise
    finally:
        dur = round(time.perf_counter() - t0, 3)
        con.execute("""UPDATE ops.pipeline_runs SET finished_at = ?, duration_s = ?, status = ?, rows_in = ?,
                       rows_out = ?, error = ? WHERE run_id = ? AND task = ? AND started_at = ?""",
                    [datetime.now(), dur, status, stats.get("rows_in"), stats.get("rows_out"), error,
                     run_id, task, started])
        log.info("%s %s in %.2fs %s", task, status, dur, {k: v for k, v in stats.items() if v is not None})
