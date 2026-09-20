"""
Simulated store systems. Each night every open store exports yesterday's sales as a CSV file, and the
loyalty system exports new members. The data is generated, but deterministic (same date = same file)
and it contains the problems a real pipeline must handle:

  - duplicated lines, missing SKUs, unknown SKUs, prices with a misplaced decimal point,
    impossible timestamps and zero quantities                       -> caught by data-quality checks
  - files that arrive a day late                                    -> picked up by the next run
  - a POS upgrade at S07 from 2026-03-01 that renames a column      -> handled schema drift (alias)
  - a broken export from S04 on 2026-08-12 (unknown column),
    re-sent correctly the next day                                  -> rejected file + recovery
  - a renovation closure and a store that opens mid-period          -> completeness rules

Footfall follows weekday and seasonal patterns (Sinhala and Tamil New Year in April, December), a growth
trend, and the *real* rainfall in the store's city when that weather has been extracted. Heavy rain keeps
shoppers at home, so the weather mart should recover that effect: it is a check that the pipeline joins the
sources correctly, not a finding about real shoppers.
"""
from __future__ import annotations

import bisect
import csv
import functools
import hashlib
import math
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb

from . import reference
from .config import Settings

SALES_COLUMNS = ["transaction_id", "line_no", "store_id", "sold_at", "sku", "quantity", "unit_price_lkr",
                 "discount_lkr", "payment_method", "customer_id"]
CUSTOMER_COLUMNS = ["customer_id", "email", "home_store_id", "signup_date", "marketing_opt_in"]

START = date(2025, 1, 1)
DRIFT_RENAME = ("S07", date(2026, 3, 1))           # unit_price_lkr -> unit_price, plus a pos_version column
BROKEN_EXPORT = ("S04", date(2026, 8, 12))         # sku -> item_code (not in the contract): rejected, re-sent
MONTH_FACTOR = [0.92, 0.95, 1.0, 1.28, 1.05, 0.97, 0.98, 1.0, 0.97, 1.0, 1.05, 1.32]
WEEKDAY_FACTOR = [0.92, 0.90, 0.93, 0.97, 1.08, 1.25, 1.15]
BASE_TRANSACTIONS = 170
LOYALTY_SHARE = 0.4
N_EXISTING_MEMBERS, NEW_MEMBERS_PER_DAY = 3500, 8


def _rng(*key) -> random.Random:
    return random.Random(int(hashlib.sha256("|".join(map(str, key)).encode()).hexdigest()[:16], 16))


# ---------------------------------------------------------------- customers
@functools.lru_cache(maxsize=1)
def _members() -> list[tuple[str, date, str, bool]]:
    """(customer_id, signup_date, home_store_id, opt_in) for every member that will ever exist."""
    out = []
    n_total = N_EXISTING_MEMBERS + NEW_MEMBERS_PER_DAY * 1100
    for i in range(1, n_total + 1):
        r = _rng("member", i)
        if i <= N_EXISTING_MEMBERS:
            signup = date(2024, 1, 1) + timedelta(days=(i * 97) % 366)
        else:
            signup = START + timedelta(days=(i - N_EXISTING_MEMBERS - 1) // NEW_MEMBERS_PER_DAY)
        open_stores = [s for s in reference.STORES if s.opened_on <= signup]
        home = r.choices(open_stores, weights=[s.size_factor for s in open_stores])[0].store_id
        out.append((f"C{i:06d}", signup, home, r.random() < 0.62))
    return out


@functools.lru_cache(maxsize=1)
def _members_by_store() -> dict[str, list[int]]:
    """Member list indexes per home store, in signup order of index (index order)."""
    by: dict[str, list[int]] = {}
    for idx, (_, _, home, _) in enumerate(_members()):
        by.setdefault(home, []).append(idx)
    return by


def _members_signed_up_by(day: date) -> int:
    """Number of members (a prefix of the member list) that have signed up on or before `day`."""
    if day < START:
        return N_EXISTING_MEMBERS
    return min(len(_members()), N_EXISTING_MEMBERS + ((day - START).days + 1) * NEW_MEMBERS_PER_DAY)


def customer_rows(day: date, initial: bool) -> list[list]:
    rows = []
    for i, (cid, signup, home, opt_in) in enumerate(_members(), start=1):
        if signup == day or (initial and signup < day):
            rows.append([cid, f"member.{i:05d}@example.com", home, signup.isoformat(), "Y" if opt_in else "N"])
    return rows


# ---------------------------------------------------------------- sales
def expected_transactions(store: reference.Store, day: date, rain_mm: float | None) -> float:
    years = (day - START).days / 365.25
    ramp = min(1.0, 0.6 + 0.4 * (day - store.opened_on).days / 60)
    rain = 1.0 if rain_mm is None else max(0.55, 1 - 0.011 * min(rain_mm, 40))
    return (BASE_TRANSACTIONS * store.size_factor * WEEKDAY_FACTOR[day.weekday()] * MONTH_FACTOR[day.month - 1]
            * (1 + 0.07 * years) * ramp * rain)


def _payment_weights(day: date) -> list[float]:
    t = min(1.0, max(0.0, (day - START).days / 700))           # cash gives way to LankaQR over two years
    return [0.55 - 0.15 * t, 0.30 + 0.02 * t, 0.10 + 0.10 * t, 0.05 + 0.03 * t]


def sales_rows(store: reference.Store, day: date, rain_mm: float | None) -> list[list]:
    """All lines for one store and business day, including the deliberate data problems."""
    r = _rng("sales", store.store_id, day)
    prods = reference.products()
    by_cat: dict[str, list[reference.Product]] = {}
    for p in prods:
        by_cat.setdefault(p.category, []).append(p)
    cats, cat_w = list(reference.CATEGORY_WEIGHTS), list(reference.CATEGORY_WEIGHTS.values())
    pay_methods, pay_w = ["Cash", "Card", "LankaQR", "Mobile wallet"], _payment_weights(day)
    members = _members_by_store().get(store.store_id, [])
    eligible = bisect.bisect_right(members, _members_signed_up_by(day) - 1)
    all_eligible = _members_signed_up_by(day)

    mean = expected_transactions(store, day, rain_mm)
    n_txn = max(0, round(r.gauss(mean, math.sqrt(mean))))
    rows: list[list] = []
    for t in range(1, n_txn + 1):
        minute = int(r.triangular(8 * 60, 22 * 60, 18 * 60))
        sold_at = datetime(day.year, day.month, day.day, minute // 60, minute % 60, r.randint(0, 59))
        customer = ""
        if r.random() < LOYALTY_SHARE:
            if eligible and r.random() < 0.8:
                customer = _members()[members[int(eligible * r.random() ** 1.6)]][0]
            else:
                customer = _members()[int(all_eligible * r.random() ** 1.6)][0]
        pay = r.choices(pay_methods, weights=pay_w)[0]
        n_lines = 1 + min(11, int(r.expovariate(1 / 1.6)))
        for line in range(1, n_lines + 1):
            p = r.choice(by_cat[r.choices(cats, weights=cat_w)[0]])
            qty = r.choice([1, 1, 1, 2, 2, 3, 4, 6]) if p.category in ("Grocery", "Fresh", "Beverages") else 1
            if r.random() < 0.004:
                qty = -1                                                     # a return
            discount = round(p.unit_price_lkr * qty * 0.10, 2) if qty > 0 and r.random() < 0.08 else 0
            row = [f"{store.store_id}-{day:%Y%m%d}-{t:05d}", line, store.store_id,
                   sold_at.strftime("%Y-%m-%d %H:%M:%S"), p.sku, qty, f"{p.unit_price_lkr:.2f}", f"{discount:.2f}",
                   pay, customer]
            x = r.random()                                                   # deliberate problems
            if x < 0.0008:
                row[4] = ""                                                  # missing SKU
            elif x < 0.0012:
                row[4] = "P999"                                              # SKU not in the catalogue
            elif x < 0.0015:
                row[6] = f"{p.unit_price_lkr * 100:.2f}"                     # decimal point slipped
            elif x < 0.0017:
                row[3] = f"{day:%Y-%m}-31 25:61:00"                          # impossible timestamp
            elif x < 0.0020:
                row[5] = 0                                                   # zero quantity
            rows.append(row)
            if r.random() < 0.0025:
                rows.append(list(row))                                       # duplicated line
    return rows


def _is_late(store_id: str, day: date) -> bool:
    return _rng("late", store_id, day).random() < 0.012


def _write_csv(path: Path, header: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def _store_file(settings: Settings, drop: date, store: reference.Store, day: date, rain: dict,
                suffix: str = "", broken: bool = False) -> tuple[Path, int]:
    rows = sales_rows(store, day, rain.get((store.city, day)))
    header = list(SALES_COLUMNS)
    if store.store_id == DRIFT_RENAME[0] and day >= DRIFT_RENAME[1]:
        header[header.index("unit_price_lkr")] = "unit_price"
        header.append("pos_version")
        rows = [row + ["POS-5.2"] for row in rows]
    if broken:
        header[header.index("sku")] = "item_code"
    path = settings.landing_dir / "sales" / f"drop_date={drop}" / f"store_{store.store_id}_{day}{suffix}.csv"
    _write_csv(path, header, rows)
    return path, len(rows)


def simulate_drop(settings: Settings, con: duckdb.DuckDBPyConnection, day: date) -> dict:
    """Write the files that arrive in the landing zone after business date `day` closes."""
    rain = {(c, d): mm for c, d, mm in con.execute(
        "SELECT city, weather_date, precipitation_mm FROM bronze.weather_daily WHERE weather_date BETWEEN ? AND ?",
        [day - timedelta(days=1), day]).fetchall()}
    stores = {s.store_id: s for s in reference.STORES}
    files, lines = [], 0
    for sid in reference.expected_stores(day):
        if _is_late(sid, day):
            continue                                                   # arrives with tomorrow's drop
        broken = (sid, day) == BROKEN_EXPORT
        p, n = _store_file(settings, day, stores[sid], day, rain, broken=broken)
        files.append(p)
        lines += n
    yesterday = day - timedelta(days=1)
    for sid in reference.expected_stores(yesterday):
        if _is_late(sid, yesterday):
            p, n = _store_file(settings, day, stores[sid], yesterday, rain, suffix="_late")
            files.append(p)
            lines += n
        if (sid, yesterday) == BROKEN_EXPORT:
            p, n = _store_file(settings, day, stores[sid], yesterday, rain, suffix="_resend")
            files.append(p)
            lines += n
    first = con.execute("SELECT count(*) FROM ops.file_manifest WHERE source = 'customers'").fetchone()[0] == 0
    cust = customer_rows(day, initial=first)
    p = settings.landing_dir / "customers" / f"drop_date={day}" / f"customers_{day}.csv"
    _write_csv(p, CUSTOMER_COLUMNS, cust)
    files.append(p)
    return {"files": len(files), "sales_lines": lines, "customers": len(cust)}
