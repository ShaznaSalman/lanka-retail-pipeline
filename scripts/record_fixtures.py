"""
Record real API responses as test fixtures, so tests and CI run offline and deterministically.

    python scripts/record_fixtures.py --start 2024-12-25 --end 2025-01-31
"""
from __future__ import annotations

import argparse
import json
import sys
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import reference  # noqa: E402
from pipeline.config import get_settings  # noqa: E402
from pipeline.extract_api import fetch_fx, fetch_weather  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    a = p.parse_args()
    s = replace(get_settings(), offline=False)
    out = s.fixtures_dir
    day = a.start
    while day <= a.end:
        path = out / "fx" / f"{day}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(fetch_fx(s, day), indent=1), encoding="utf-8")
        day += timedelta(days=1)
    for city in reference.CITIES:
        payload = fetch_weather(s, city, a.start, a.end)
        path = out / "weather" / f"{city.name.lower().replace(' ', '_')}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, indent=1), encoding="utf-8")
    print(f"recorded fixtures in {out}")


if __name__ == "__main__":
    main()
