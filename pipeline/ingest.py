"""
File ingestion: landing zone -> bronze.

For every new file in the landing zone (new = its SHA-256 is not in ops.file_manifest):
  1. match the file name against the data contract and read the header;
  2. map the header onto the contract (known aliases are renamed, expected extras dropped); if a contract
     column is still missing the whole file is rejected, kept for inspection and an alert is raised;
  3. evaluate the contract's row rules in DuckDB: rows that break an error rule go to the quarantine table,
     warnings are kept on the row;
  4. write the file, as received plus lineage columns, to the Parquet lake (bronze/<dataset>/business_date=...)
     and append the rows to the bronze tables, in one transaction with the manifest entry.

Running it twice is safe: a file already in the manifest is skipped. Personal data is pseudonymised here, before
anything is stored: the email address is replaced by a salted SHA-256 hash.
"""
from __future__ import annotations

import csv
import functools
import hashlib
import logging
import re
import shutil
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import yaml

from . import reference
from .config import Settings

log = logging.getLogger(__name__)
CONTRACT_DIR = Path(__file__).parent / "contracts"


@dataclass
class Contract:
    dataset: str
    version: int
    file_pattern: re.Pattern
    columns: list[str]
    aliases: dict[str, str]
    ignored: set[str]
    rules: list[dict]
    pii: dict[str, str] = field(default_factory=dict)


@functools.cache
def load_contract(name: str) -> Contract:
    raw = yaml.safe_load((CONTRACT_DIR / f"{name}.yml").read_text(encoding="utf-8"))
    return Contract(
        dataset=raw["dataset"], version=raw["version"], file_pattern=re.compile(raw["file_pattern"]),
        columns=[c["name"] for c in raw["columns"]], aliases=raw.get("aliases") or {},
        ignored=set(raw.get("ignored_columns") or []), rules=raw["rules"],
        pii={c["name"]: c["pii"] for c in raw["columns"] if "pii" in c})


@dataclass
class SchemaCheck:
    ok: bool
    select: list[str]            # SQL select items mapping the received columns onto the contract
    notes: list[str]


def check_schema(contract: Contract, header: list[str]) -> SchemaCheck:
    """Map a received header onto the contract; detects renamed, missing, unexpected and reordered columns."""
    notes, mapping = [], {}
    for col in header:
        target = contract.aliases.get(col, col)
        if target != col:
            notes.append(f"renamed {col}->{target}")
        if target in contract.columns:
            mapping[target] = col
        elif col in contract.ignored:
            notes.append(f"dropped expected extra column {col}")
        else:
            notes.append(f"unexpected column {col}")
    missing = [c for c in contract.columns if c not in mapping]
    if missing:
        notes.append("missing column " + ", ".join(missing))
    received_order = [contract.aliases.get(c, c) for c in header if contract.aliases.get(c, c) in contract.columns]
    if not missing and received_order != contract.columns:
        notes.append("columns reordered")
    select = [f'"{mapping[c]}" AS {c}' for c in contract.columns if c in mapping]
    return SchemaCheck(ok=not missing, select=select, notes=notes)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _header(path: Path) -> list[str]:
    with path.open(newline="", encoding="utf-8") as f:
        return next(csv.reader(f), [])


def _catalogue(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE OR REPLACE TEMP TABLE _catalogue (sku VARCHAR, list_price DOUBLE)")
    con.executemany("INSERT INTO _catalogue VALUES (?, ?)", [(p.sku, p.unit_price_lkr) for p in reference.products()])


def _issue_expr(rules: list[dict], severity: str) -> str:
    """SQL that lists the names of the rules of this severity a row breaks, or NULL."""
    parts = [f"CASE WHEN coalesce(({r['sql']}), false) THEN NULL ELSE '{r['name']}' END"
             for r in rules if r["severity"] == severity]
    return f"NULLIF(concat_ws(';', {', '.join(parts)}), '')" if parts else "NULL"


@dataclass
class FileResult:
    file: str
    dataset: str
    status: str
    rows: int = 0
    quarantined: int = 0
    notes: list[str] = field(default_factory=list)


def _manifest(con, sha, source, path, bdate, store, drop, rows, status, notes, bronze_path, run_id):
    now = datetime.now()
    con.execute("INSERT INTO ops.file_manifest VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [sha, source, path.name, bdate, store, drop, rows, status, "; ".join(notes) or None,
                 bronze_path, now, now if status == "loaded" else None, run_id])


def ingest_file(settings: Settings, con: duckdb.DuckDBPyConnection, path: Path, run_id: str) -> FileResult | None:
    dataset = "sales_lines" if path.parent.parent.name == "sales" else "customers"
    contract = load_contract(dataset)
    m = contract.file_pattern.match(path.name)
    sha = sha256_file(path)
    if con.execute("SELECT 1 FROM ops.file_manifest WHERE file_sha256 = ?", [sha]).fetchone():
        return None                                                     # already processed
    drop = date.fromisoformat(path.parent.name.split("=", 1)[1]) if "=" in path.parent.name else None
    if not m:
        _manifest(con, sha, dataset, path, None, None, drop, None, "rejected", ["file name does not match contract"],
                  None, run_id)
        _keep_rejected(settings, path)
        return FileResult(path.name, dataset, "rejected", notes=["file name does not match contract"])
    bdate = date.fromisoformat(m["business_date"])
    store = m.groupdict().get("store_id")
    schema = check_schema(contract, _header(path))
    if not schema.ok:
        n = sum(1 for _ in path.open(encoding="utf-8")) - 1
        _manifest(con, sha, dataset, path, bdate, store, drop, n, "rejected", schema.notes, None, run_id)
        _keep_rejected(settings, path)
        log.error("rejected %s: %s", path.name, "; ".join(schema.notes))
        return FileResult(path.name, dataset, "rejected", rows=n, notes=schema.notes)

    now = datetime.now().replace(microsecond=0)
    lineage = (f"DATE '{bdate}' AS _business_date, '{path.name}' AS _source_file, '{sha}' AS _file_sha256, "
               f"TIMESTAMP '{now}' AS _ingested_at")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _raw AS
        SELECT {', '.join(schema.select)}, {lineage}, row_number() OVER () AS _row_number,
               {f"'{store}'" if store else 'NULL'} AS _file_store_id
        FROM read_csv(?, header = true, all_varchar = true, auto_detect = false,
                      columns = {{{', '.join(f"'{c}': 'VARCHAR'" for c in _header(path))}}})""", [str(path)])
    if "email" in contract.pii:
        con.execute("ALTER TABLE _raw ADD COLUMN email_sha256 VARCHAR")
        con.execute("UPDATE _raw SET email_sha256 = sha256(? || lower(trim(email))), email = NULL",
                    [settings.pii_salt])
    if dataset == "sales_lines":
        _catalogue(con)
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE _checked AS
        SELECT t.*, {_issue_expr(contract.rules, 'error')} AS _error, {_issue_expr(contract.rules, 'warn')} AS _warn
        FROM _raw t""")
    total, bad = con.execute("SELECT count(*), count(_error) FROM _checked").fetchone()

    part = settings.bronze_dir / dataset / f"business_date={bdate}"
    part.mkdir(parents=True, exist_ok=True)
    parquet = part / f"{path.stem}_{sha[:8]}.parquet"
    keep = [c for c in contract.columns if c != "email"] + (["email_sha256"] if "email" in contract.pii else [])
    lineage_cols = ["_business_date", "_source_file", "_file_sha256", "_row_number", "_ingested_at"]
    con.execute(f"COPY (SELECT {', '.join(keep + lineage_cols)}, _error AS _dq_issue, _warn AS _dq_warning "
                f"FROM _checked) TO '{parquet.as_posix()}' (FORMAT parquet, COMPRESSION zstd)")

    con.execute("BEGIN")
    try:
        if dataset == "sales_lines":
            cols = ", ".join(keep + lineage_cols)
            con.execute(f"INSERT INTO bronze.sales_lines SELECT {cols}, _warn FROM _checked WHERE _error IS NULL")
            con.execute(f"INSERT INTO bronze.sales_quarantine SELECT {cols}, _error FROM _checked "
                        "WHERE _error IS NOT NULL")
        else:
            con.execute("INSERT INTO bronze.customers SELECT customer_id, email_sha256, home_store_id, signup_date, "
                        "marketing_opt_in, _business_date, _source_file, _file_sha256, _ingested_at "
                        "FROM _checked WHERE _error IS NULL")
        _manifest(con, sha, dataset, path, bdate, store, drop, total, "loaded", schema.notes,
                  parquet.relative_to(settings.data_dir).as_posix(), run_id)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        parquet.unlink(missing_ok=True)
        raise
    return FileResult(path.name, dataset, "loaded", rows=total, quarantined=bad, notes=schema.notes)


def _keep_rejected(settings: Settings, path: Path) -> None:
    dest = settings.lake_dir / "rejected" / path.parent.name / path.name
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(path, dest)


def ingest_landing(settings: Settings, con: duckdb.DuckDBPyConnection, run_id: str) -> list[FileResult]:
    """Ingest every new file in the landing zone, customers first so sales can refer to new members."""
    results = []
    for source in ("customers", "sales"):
        for path in sorted((settings.landing_dir / source).glob("drop_date=*/*.csv")):
            r = ingest_file(settings, con, path, run_id)
            if r:
                results.append(r)
    return results


def purge_landing(settings: Settings, today: date) -> int:
    """Delete landing folders older than the retention period; the Parquet lake keeps the data."""
    cutoff, removed = today - timedelta(days=settings.landing_retention_days), 0
    for folder in settings.landing_dir.glob("*/drop_date=*"):
        if date.fromisoformat(folder.name.split("=", 1)[1]) < cutoff:
            shutil.rmtree(folder)
            removed += 1
    return removed
