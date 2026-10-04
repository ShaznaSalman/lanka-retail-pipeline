from datetime import date, timedelta

import pytest

from pipeline import quality, tasks


def _load(settings, start, days):
    tasks.extract_apis(start + timedelta(days=days - 1), "t", start=start - timedelta(days=1), settings=settings)
    for i in range(days):
        d = start + timedelta(days=i)
        tasks.simulate_store_exports(d, "t", settings=settings)
        tasks.ingest_files(d, "t", settings=settings)


def test_checks_pass_on_a_normal_day(settings, con):
    con.close()
    _load(settings, date(2025, 1, 1), 3)
    from pipeline.warehouse import connect
    with connect(settings) as c:
        checks = {x.name: x for x in quality.check_ingestion(c, date(2025, 1, 3))}
    assert checks["has_rows"].status == "pass"
    assert checks["quarantine_rate"].status in ("pass", "warn")
    assert checks["files_rejected"].status == "pass"
    assert checks["freshness"].status == "pass"
    assert checks["complete_for_day"].status == "pass"


def test_missing_store_is_flagged(settings, con):
    con.close()
    _load(settings, date(2025, 1, 1), 2)
    from pipeline.warehouse import connect
    with connect(settings) as c:
        c.execute("DELETE FROM ops.file_manifest WHERE store_id = 'S03' AND business_date = '2025-01-02'")
        checks = {x.name: x for x in quality.check_ingestion(c, date(2025, 1, 2))}
    assert checks["stores_reported_today"].status == "warn"
    assert "S03" in checks["stores_reported_today"].details


def test_a_day_without_sales_blocks_the_run(settings, con):
    with pytest.raises(quality.DataQualityError):
        quality.record(settings, con, "t", date(2025, 1, 2), quality.check_ingestion(con, date(2025, 1, 2)), "test")
    alerts = con.execute("SELECT level, title FROM ops.alerts").fetchall()
    assert any(level == "critical" and "has_rows" in title for level, title in alerts)
    assert con.execute("SELECT count(*) FROM ops.dq_results WHERE status = 'fail'").fetchone()[0] >= 1
