"""DuckDB warehouse connection and the operational (ops) tables used for observability."""
from __future__ import annotations

import contextlib
from collections.abc import Iterator

import duckdb

from .config import Settings

DDL = """
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS ops;

-- one row per landing file seen; makes ingestion idempotent (same file = same sha256 = skipped)
CREATE TABLE IF NOT EXISTS ops.file_manifest (
    file_sha256    VARCHAR PRIMARY KEY,
    source         VARCHAR NOT NULL,          -- sales | customers
    file_name      VARCHAR NOT NULL,
    business_date  DATE,
    store_id       VARCHAR,
    drop_date      DATE,
    rows_in_file   BIGINT,
    status         VARCHAR NOT NULL,          -- ingested | loaded | rejected
    schema_notes   VARCHAR,
    bronze_path    VARCHAR,
    ingested_at    TIMESTAMP NOT NULL,
    loaded_at      TIMESTAMP,
    run_id         VARCHAR
);

-- every task execution, for monitoring durations, failures and volumes
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id         VARCHAR NOT NULL,
    task           VARCHAR NOT NULL,
    logical_date   DATE,
    started_at     TIMESTAMP NOT NULL,
    finished_at    TIMESTAMP,
    duration_s     DOUBLE,
    status         VARCHAR NOT NULL,          -- running | success | failed
    rows_in        BIGINT,
    rows_out       BIGINT,
    error          VARCHAR
);

-- results of every data-quality check
CREATE TABLE IF NOT EXISTS ops.dq_results (
    run_id         VARCHAR NOT NULL,
    checked_at     TIMESTAMP NOT NULL,
    dataset        VARCHAR NOT NULL,
    check_name     VARCHAR NOT NULL,
    severity       VARCHAR NOT NULL,          -- error | warn
    status         VARCHAR NOT NULL,          -- pass | warn | fail
    failed_rows    BIGINT,
    total_rows     BIGINT,
    details        VARCHAR,
    logical_date   DATE
);

CREATE TABLE IF NOT EXISTS ops.alerts (
    raised_at      TIMESTAMP NOT NULL,
    run_id         VARCHAR,
    level          VARCHAR NOT NULL,          -- warning | critical
    title          VARCHAR NOT NULL,
    body           VARCHAR,
    delivered_to   VARCHAR
);

-- raw API data, upserted by key
CREATE TABLE IF NOT EXISTS bronze.fx_rates (
    rate_date      DATE PRIMARY KEY,
    usd_lkr        DOUBLE, usd_inr DOUBLE, usd_eur DOUBLE, usd_gbp DOUBLE,
    source         VARCHAR, fetched_at TIMESTAMP
);
CREATE TABLE IF NOT EXISTS bronze.weather_daily (
    city           VARCHAR NOT NULL,
    weather_date   DATE NOT NULL,
    temp_max_c     DOUBLE, temp_min_c DOUBLE, precipitation_mm DOUBLE, rain_hours DOUBLE,
    source         VARCHAR, fetched_at TIMESTAMP,
    PRIMARY KEY (city, weather_date)
);

-- validated landing rows (all text, exactly as received) and the rows that failed validation
CREATE TABLE IF NOT EXISTS bronze.sales_lines (
    transaction_id VARCHAR, line_no VARCHAR, store_id VARCHAR, sold_at VARCHAR, sku VARCHAR,
    quantity VARCHAR, unit_price_lkr VARCHAR, discount_lkr VARCHAR, payment_method VARCHAR, customer_id VARCHAR,
    _business_date DATE, _source_file VARCHAR, _file_sha256 VARCHAR, _row_number BIGINT, _ingested_at TIMESTAMP,
    _dq_warning VARCHAR
);
CREATE TABLE IF NOT EXISTS bronze.sales_quarantine (
    transaction_id VARCHAR, line_no VARCHAR, store_id VARCHAR, sold_at VARCHAR, sku VARCHAR,
    quantity VARCHAR, unit_price_lkr VARCHAR, discount_lkr VARCHAR, payment_method VARCHAR, customer_id VARCHAR,
    _business_date DATE, _source_file VARCHAR, _file_sha256 VARCHAR, _row_number BIGINT, _ingested_at TIMESTAMP,
    _dq_issue VARCHAR
);
CREATE TABLE IF NOT EXISTS bronze.customers (
    customer_id VARCHAR, email_sha256 VARCHAR, home_store_id VARCHAR, signup_date VARCHAR, marketing_opt_in VARCHAR,
    _business_date DATE, _source_file VARCHAR, _file_sha256 VARCHAR, _ingested_at TIMESTAMP
);
"""


@contextlib.contextmanager
def connect(settings: Settings, read_only: bool = False) -> Iterator[duckdb.DuckDBPyConnection]:
    settings.ensure_dirs()
    con = duckdb.connect(str(settings.duckdb_path), read_only=read_only)
    try:
        if not read_only:
            con.execute(DDL)
        yield con
    finally:
        con.close()
