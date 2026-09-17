"""
Reference data for the simulated store chain: cities, stores, products, closures and monthly costs.

This is the "master data" a real retailer would keep in an ERP. It is written to dbt seeds
(`python -m pipeline seeds`) so the warehouse and the simulator always agree.
Prices are illustrative LKR values, not real market prices.
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date
from pathlib import Path


@dataclass(frozen=True)
class City:
    name: str
    province: str
    lat: float
    lon: float


@dataclass(frozen=True)
class Store:
    store_id: str
    name: str
    city: str
    size_factor: float          # relative footfall
    opened_on: date


@dataclass(frozen=True)
class Product:
    sku: str
    name: str
    category: str
    unit_price_lkr: float
    unit_cost_lkr: float


CITIES = [
    City("Colombo", "Western", 6.9271, 79.8612),
    City("Kandy", "Central", 7.2906, 80.6337),
    City("Galle", "Southern", 6.0535, 80.2210),
    City("Jaffna", "Northern", 9.6615, 80.0255),
    City("Negombo", "Western", 7.2008, 79.8737),
    City("Kurunegala", "North Western", 7.4863, 80.3647),
    City("Matara", "Southern", 5.9549, 80.5550),
    City("Anuradhapura", "North Central", 8.3114, 80.4037),
    City("Batticaloa", "Eastern", 7.7310, 81.6747),
    City("Nuwara Eliya", "Central", 6.9497, 80.7891),
]

STORES = [
    Store("S01", "Colombo Flagship", "Colombo", 1.6, date(2019, 3, 1)),
    Store("S02", "Kandy City", "Kandy", 1.1, date(2020, 1, 15)),
    Store("S03", "Galle Fort", "Galle", 0.9, date(2020, 8, 1)),
    Store("S04", "Jaffna Town", "Jaffna", 0.8, date(2021, 2, 1)),
    Store("S05", "Negombo Beach Road", "Negombo", 0.9, date(2021, 6, 1)),
    Store("S06", "Kurunegala Central", "Kurunegala", 1.0, date(2022, 1, 10)),
    Store("S07", "Matara Town", "Matara", 0.8, date(2022, 9, 1)),
    Store("S08", "Anuradhapura New Town", "Anuradhapura", 0.7, date(2023, 4, 1)),
    Store("S09", "Batticaloa Lagoon", "Batticaloa", 0.7, date(2023, 11, 1)),
    Store("S10", "Nuwara Eliya Hills", "Nuwara Eliya", 0.6, date(2025, 6, 1)),   # opens during the data period
]

# (store_id, first closed day, last closed day, reason): no files are expected on these days
CLOSURES = [
    ("S09", date(2025, 9, 1), date(2025, 9, 14), "Renovation"),
    ("S03", date(2026, 5, 20), date(2026, 5, 22), "Flooding"),
]

# category: (gross margin, [(name, price LKR)])
CATALOGUE = {
    "Grocery": (0.12, [
        ("Samba rice 5kg", 1650), ("Red dhal 1kg", 420), ("White sugar 1kg", 290), ("Coconut oil 1L", 780),
        ("Wheat flour 1kg", 240), ("Milk powder 400g", 1150), ("Ceylon tea 400g", 650), ("Canned mackerel 425g", 590),
        ("Eggs 10 pack", 520), ("Sandwich bread", 190), ("Cream crackers 500g", 450), ("Curry powder 250g", 380),
        ("Instant noodles", 140), ("Soya meat 100g", 180), ("Chickpeas 500g", 520),
    ]),
    "Fresh": (0.18, [
        ("Carrots 500g", 240), ("Big onions 1kg", 380), ("Potatoes 1kg", 420), ("Bananas 1kg", 360),
        ("Chicken 1kg", 1450), ("Fresh fish 500g", 900), ("Tomatoes 500g", 260), ("Green chillies 100g", 90),
        ("Limes 250g", 150), ("Coconut", 130), ("Papaya", 280), ("Leeks 500g", 220),
    ]),
    "Beverages": (0.20, [
        ("Soft drink 1.5L", 390), ("Bottled water 1.5L", 130), ("Mango juice 1L", 520), ("Energy drink", 450),
        ("King coconut", 150), ("Instant coffee 200g", 1400), ("Fresh milk 1L", 560), ("Ginger beer 400ml", 220),
        ("Iced coffee 180ml", 200), ("Yoghurt drink", 160),
    ]),
    "Household": (0.22, [
        ("Laundry detergent 1kg", 720), ("Dishwash liquid 500ml", 390), ("Toilet rolls 4 pack", 620),
        ("Mosquito coils", 220), ("Garbage bags", 350), ("Floor cleaner 1L", 540), ("Matchboxes 10 pack", 60),
        ("LED bulb 9W", 450), ("Kitchen sponges", 180), ("Aluminium foil", 490),
    ]),
    "Personal care": (0.25, [
        ("Bath soap", 160), ("Shampoo 180ml", 690), ("Toothpaste 120g", 330), ("Toothbrush", 210),
        ("Body lotion 400ml", 950), ("Herbal hair oil", 420), ("Sanitary pads", 480), ("Baby diapers 40", 2900),
        ("Hand wash 250ml", 380), ("Deodorant", 890), ("Sunscreen 50ml", 1650),
    ]),
    "Electronics": (0.30, [
        ("Phone charger", 1900), ("Wireless earbuds", 3500), ("Power bank 10000mAh", 6500),
        ("Extension cord", 2800), ("Rechargeable fan", 12500), ("Electric kettle", 6900), ("Rice cooker", 14500),
        ("LED torch", 1500), ("USB cable", 650), ("AA batteries 4 pack", 580),
    ]),
}

# relative chance that a basket line comes from each category
CATEGORY_WEIGHTS = {"Grocery": 0.34, "Fresh": 0.22, "Beverages": 0.18, "Household": 0.11,
                    "Personal care": 0.11, "Electronics": 0.04}

# monthly operating costs per unit of store size, LKR
MONTHLY_COSTS = {"Rent": 450_000, "Staff": 620_000, "Utilities": 135_000, "Marketing": 60_000}


def products() -> list[Product]:
    out, n = [], 1
    for category, (margin, items) in CATALOGUE.items():
        for name, price in items:
            out.append(Product(f"P{n:03d}", name, category, float(price), round(price * (1 - margin), 2)))
            n += 1
    return out


def city(name: str) -> City:
    return next(c for c in CITIES if c.name == name)


def is_closed(store_id: str, day: date) -> bool:
    return any(s == store_id and a <= day <= b for s, a, b, _ in CLOSURES)


def expected_stores(day: date) -> list[str]:
    """Stores that should send a sales file for this business date."""
    return [s.store_id for s in STORES if s.opened_on <= day and not is_closed(s.store_id, day)]


def write_seeds(seed_dir: Path) -> list[Path]:
    seed_dir.mkdir(parents=True, exist_ok=True)
    files = {
        "cities.csv": (["city", "province", "latitude", "longitude"],
                       [[c.name, c.province, c.lat, c.lon] for c in CITIES]),
        "stores.csv": (["store_id", "store_name", "city", "size_factor", "opened_on"],
                       [[s.store_id, s.name, s.city, s.size_factor, s.opened_on.isoformat()] for s in STORES]),
        "products.csv": (["sku", "product_name", "category", "list_price_lkr", "unit_cost_lkr"],
                         [[p.sku, p.name, p.category, p.unit_price_lkr, p.unit_cost_lkr] for p in products()]),
        "store_closures.csv": (["store_id", "closed_from", "closed_to", "reason"],
                               [[s, a.isoformat(), b.isoformat(), r] for s, a, b, r in CLOSURES]),
        "store_monthly_costs.csv": (["store_id", "cost_type", "monthly_cost_lkr"],
                                    [[s.store_id, k, round(v * s.size_factor)] for s in STORES
                                     for k, v in MONTHLY_COSTS.items()]),
    }
    written = []
    for name, (header, rows) in files.items():
        p = seed_dir / name
        with p.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(header)
            w.writerows(rows)
        written.append(p)
    return written
