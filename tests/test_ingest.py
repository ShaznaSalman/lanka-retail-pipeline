import csv
from datetime import date

import duckdb

from pipeline import ingest
from pipeline.simulator import CUSTOMER_COLUMNS, SALES_COLUMNS

GOOD = ["S01-20250102-00001", "1", "S01", "2025-01-02 10:15:00", "P001", "2", "{price}", "0.00", "Cash", ""]


def _write(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    return path


def _sales_file(settings, rows, name="store_S01_2025-01-02.csv", header=SALES_COLUMNS):
    return _write(settings.landing_dir / "sales" / "drop_date=2025-01-02" / name, header, rows)


def _price(sku="P001"):
    from pipeline import reference
    return next(p.unit_price_lkr for p in reference.products() if p.sku == sku)


def test_bad_rows_are_quarantined_with_the_rule_they_broke(settings, con):
    price = f"{_price():.2f}"
    good = [x.format(price=price) for x in GOOD]
    rows = [
        good,
        [*good[:4], "", *good[5:]],                                   # missing sku
        [*good[:4], "P999", *good[5:]],                               # unknown sku
        [*good[:6], f"{_price() * 100:.2f}", *good[7:]],              # decimal point slipped
        [*good[:3], "2025-01-31 25:61:00", *good[4:]],                # impossible time
        [*good[:5], "0", *good[6:]],                                  # zero quantity
        [*good[:3], "2025-01-01 23:59:00", *good[4:]],                # belongs to another day
        [*good[:8], "Barter", good[9]],                               # unknown payment method: warning only
    ]
    r = ingest.ingest_file(settings, con, _sales_file(settings, rows), "test")
    assert r.status == "loaded" and r.rows == 8 and r.quarantined == 6
    issues = [x[0] for x in con.execute("SELECT _dq_issue FROM bronze.sales_quarantine ORDER BY _row_number").fetchall()]
    assert issues[0].startswith("sku_present")
    assert "sku_in_catalogue" in issues[1]
    assert issues[2] == "price_near_list_price"
    assert "sold_at_valid" in issues[3]
    assert issues[4] == "quantity_nonzero_integer"
    assert issues[5] == "sold_on_business_date"
    warnings = con.execute("SELECT _dq_warning FROM bronze.sales_lines ORDER BY _row_number").fetchall()
    assert warnings == [(None,), ("payment_method_known",)]


def test_ingestion_is_idempotent(settings, con):
    price = f"{_price():.2f}"
    path = _sales_file(settings, [[x.format(price=price) for x in GOOD]])
    assert ingest.ingest_file(settings, con, path, "run1").status == "loaded"
    assert ingest.ingest_file(settings, con, path, "run2") is None
    assert con.execute("SELECT count(*) FROM bronze.sales_lines").fetchone()[0] == 1
    assert con.execute("SELECT count(*) FROM ops.file_manifest").fetchone()[0] == 1


def test_file_with_unknown_schema_is_rejected_whole(settings, con):
    header = [("item_code" if c == "sku" else c) for c in SALES_COLUMNS]
    price = f"{_price():.2f}"
    path = _sales_file(settings, [[x.format(price=price) for x in GOOD]], header=header)
    r = ingest.ingest_file(settings, con, path, "run1")
    assert r.status == "rejected"
    assert con.execute("SELECT count(*) FROM bronze.sales_lines").fetchone()[0] == 0
    status, notes = con.execute("SELECT status, schema_notes FROM ops.file_manifest").fetchone()
    assert status == "rejected" and "missing column sku" in notes
    assert (settings.lake_dir / "rejected" / "drop_date=2025-01-02" / path.name).exists()


def test_rows_land_in_the_parquet_lake_with_lineage(settings, con):
    price = f"{_price():.2f}"
    ingest.ingest_file(settings, con, _sales_file(settings, [[x.format(price=price) for x in GOOD]]), "run1")
    files = list((settings.bronze_dir / "sales_lines" / "business_date=2025-01-02").glob("*.parquet"))
    assert len(files) == 1
    row = duckdb.connect().execute(f"SELECT _source_file, _file_sha256, sku FROM '{files[0].as_posix()}'").fetchone()
    assert row[0] == "store_S01_2025-01-02.csv" and len(row[1]) == 64 and row[2] == "P001"


def test_customer_email_is_hashed_and_never_stored(settings, con):
    path = _write(settings.landing_dir / "customers" / "drop_date=2025-01-02" / "customers_2025-01-02.csv",
                  CUSTOMER_COLUMNS, [["C000001", "Someone@Example.com ", "S01", "2025-01-02", "Y"]])
    assert ingest.ingest_file(settings, con, path, "run1").status == "loaded"
    cid, h = con.execute("SELECT customer_id, email_sha256 FROM bronze.customers").fetchone()
    expected = duckdb.connect().execute("SELECT sha256('test-salt' || 'someone@example.com')").fetchone()[0]
    assert cid == "C000001" and h == expected
    parquet = next((settings.bronze_dir / "customers").rglob("*.parquet"))
    assert b"someone@example" not in parquet.read_bytes().lower()


def test_purge_landing_keeps_recent_drops(settings):
    for d in ("2025-01-01", "2025-01-09", "2025-01-10"):
        (settings.landing_dir / "sales" / f"drop_date={d}").mkdir(parents=True)
    assert ingest.purge_landing(settings, date(2025, 1, 10)) == 1
    left = sorted(p.name for p in (settings.landing_dir / "sales").iterdir())
    assert left == ["drop_date=2025-01-09", "drop_date=2025-01-10"]
