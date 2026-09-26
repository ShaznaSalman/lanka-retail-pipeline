from __future__ import annotations

from pathlib import Path

import pytest

from pipeline.config import ROOT, Settings
from pipeline.warehouse import connect


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    """Isolated, offline settings: a fresh warehouse per test and API responses from tests/fixtures."""
    return Settings(
        data_dir=tmp_path / "data",
        duckdb_path=tmp_path / "data" / "warehouse" / "test.duckdb",
        dbt_dir=ROOT / "dbt",
        fixtures_dir=ROOT / "tests" / "fixtures",
        offline=True,
        pii_salt="test-salt",
        slack_webhook_url=None,
    )


@pytest.fixture
def con(settings):
    with connect(settings) as c:
        yield c
