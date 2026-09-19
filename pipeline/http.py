"""HTTP helper: retries with back-off, fallback URLs, and an offline mode that reads recorded fixtures."""
from __future__ import annotations

import json
import logging
import time

import requests

from .config import Settings

log = logging.getLogger(__name__)


class NotAvailable(Exception):
    """The data does not exist (yet) at any source, e.g. today's FX file is not published."""


def get_json(urls: list[str], settings: Settings, params: dict | None = None, retries: int = 3) -> dict:
    last_error: Exception | None = None
    not_found = 0
    for url in urls:
        for attempt in range(1, retries + 1):
            try:
                r = requests.get(url, params=params, timeout=settings.http_timeout,
                                 headers={"User-Agent": "lanka-retail-pipeline/1.0"})
                if r.status_code == 404:
                    not_found += 1
                    break                                    # try the next source
                r.raise_for_status()
                return r.json()
            except (requests.RequestException, json.JSONDecodeError) as e:
                last_error = e
                wait = 2 ** attempt
                log.warning("GET %s failed (attempt %s/%s): %s; retrying in %ss", url, attempt, retries, e, wait)
                time.sleep(wait)
    if not_found == len(urls):
        raise NotAvailable(f"not found at any of {len(urls)} sources")
    raise RuntimeError(f"all sources failed: {last_error}")


def read_fixture(settings: Settings, *parts: str) -> dict:
    p = settings.fixtures_dir.joinpath(*parts)
    if not p.exists():
        raise NotAvailable(f"no fixture {p}")
    return json.loads(p.read_text(encoding="utf-8"))
