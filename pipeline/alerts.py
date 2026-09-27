"""Alerts: always stored in ops.alerts; also posted to Slack when SLACK_WEBHOOK_URL is set."""
from __future__ import annotations

import logging
from datetime import datetime

import duckdb
import requests

from .config import Settings

log = logging.getLogger(__name__)


def raise_alert(settings: Settings, con: duckdb.DuckDBPyConnection, run_id: str | None, level: str, title: str,
                body: str = "") -> None:
    delivered = ["ops.alerts"]
    if settings.slack_webhook_url and not settings.offline:
        icon = ":red_circle:" if level == "critical" else ":warning:"
        try:
            requests.post(settings.slack_webhook_url, json={"text": f"{icon} *{title}*\n{body}"},
                          timeout=settings.http_timeout).raise_for_status()
            delivered.append("slack")
        except requests.RequestException as exc:            # an alert must never break the pipeline
            log.warning("could not post alert to Slack: %s", exc)
    con.execute("INSERT INTO ops.alerts VALUES (?, ?, ?, ?, ?, ?)",
                [datetime.now(), run_id, level, title, body, ",".join(delivered)])
    (log.error if level == "critical" else log.warning)("ALERT [%s] %s %s", level, title, body)
