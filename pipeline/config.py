"""Settings, read from environment variables so the same code runs locally, in Airflow and in CI."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _path(name: str, default: Path) -> Path:
    return Path(os.environ.get(name, str(default))).resolve()


@dataclass(frozen=True)
class Settings:
    data_dir: Path = field(default_factory=lambda: _path("PIPELINE_DATA_DIR", ROOT / "data"))
    duckdb_path: Path = field(default_factory=lambda: _path("DUCKDB_PATH", ROOT / "data" / "warehouse" / "lanka_retail.duckdb"))
    dbt_dir: Path = field(default_factory=lambda: _path("DBT_PROJECT_DIR", ROOT / "dbt"))
    dbt_bin: str = field(default_factory=lambda: os.environ.get("DBT_BIN", "dbt"))
    fixtures_dir: Path = field(default_factory=lambda: _path("PIPELINE_FIXTURES_DIR", ROOT / "tests" / "fixtures"))
    # offline: read API responses from recorded fixtures instead of the network (tests and CI)
    offline: bool = field(default_factory=lambda: os.environ.get("PIPELINE_OFFLINE", "0") == "1")
    # salt for hashing personal data; set a secret value in production
    pii_salt: str = field(default_factory=lambda: os.environ.get("PII_SALT", "local-dev-salt"))
    landing_retention_days: int = field(default_factory=lambda: int(os.environ.get("LANDING_RETENTION_DAYS", "7")))
    slack_webhook_url: str | None = field(default_factory=lambda: os.environ.get("SLACK_WEBHOOK_URL") or None)
    http_timeout: int = field(default_factory=lambda: int(os.environ.get("HTTP_TIMEOUT", "30")))
    # read-only snapshot for the API and dashboard; defaults to <data_dir>/serving/lanka_retail_serving.duckdb
    serving_db: Path | None = field(default_factory=lambda: _path("SERVING_DB_PATH", Path()) if os.environ.get("SERVING_DB_PATH")
                                    else None)

    @property
    def landing_dir(self) -> Path:
        return self.data_dir / "landing"

    @property
    def lake_dir(self) -> Path:
        return self.data_dir / "lake"

    @property
    def bronze_dir(self) -> Path:
        return self.lake_dir / "bronze"

    @property
    def serving_path(self) -> Path:
        return self.serving_db or self.data_dir / "serving" / "lanka_retail_serving.duckdb"

    def ensure_dirs(self) -> None:
        for p in (self.landing_dir, self.bronze_dir, self.duckdb_path.parent):
            p.mkdir(parents=True, exist_ok=True)


def get_settings() -> Settings:
    return Settings()
