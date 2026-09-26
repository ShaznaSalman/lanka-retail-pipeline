from datetime import date

from pipeline import reference, simulator


def test_sales_are_deterministic():
    store = reference.STORES[0]
    assert simulator.sales_rows(store, date(2025, 3, 5), 0.0) == simulator.sales_rows(store, date(2025, 3, 5), 0.0)


def test_rain_reduces_expected_traffic():
    store = reference.STORES[0]
    dry = simulator.expected_transactions(store, date(2025, 3, 5), 0.0)
    wet = simulator.expected_transactions(store, date(2025, 3, 5), 35.0)
    assert wet < 0.7 * dry


def test_expected_stores_respect_openings_and_closures():
    assert "S10" not in reference.expected_stores(date(2025, 5, 31))
    assert "S10" in reference.expected_stores(date(2025, 6, 1))
    assert "S09" not in reference.expected_stores(date(2025, 9, 5))
    assert "S09" in reference.expected_stores(date(2025, 9, 15))


def test_drop_contains_drift_and_broken_export(settings, con):
    simulator.simulate_drop(settings, con, date(2026, 8, 12))
    files = {p.name: p for p in (settings.landing_dir / "sales").rglob("*.csv")}
    s07 = files["store_S07_2026-08-12.csv"].read_text().splitlines()[0]
    assert "unit_price," in s07 and s07.endswith("pos_version")
    assert "item_code" in files["store_S04_2026-08-12.csv"].read_text().splitlines()[0]

    simulator.simulate_drop(settings, con, date(2026, 8, 13))
    resent = list((settings.landing_dir / "sales").rglob("store_S04_2026-08-12_resend.csv"))
    assert resent and "item_code" not in resent[0].read_text().splitlines()[0]


def test_customer_emails_use_reserved_example_domain():
    rows = simulator.customer_rows(date(2025, 1, 1), initial=True)
    assert len(rows) > 3000
    assert all(r[1].endswith("@example.com") for r in rows)
