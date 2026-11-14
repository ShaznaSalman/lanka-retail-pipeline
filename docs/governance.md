# Governance: lineage, access and sensitive data

## Lineage

Lineage is recorded at three levels:

| Level | Where | Answers |
|---|---|---|
| **Row** | Every bronze row carries `_source_file`, `_file_sha256`, `_row_number` and `_ingested_at`; silver and gold keep `source_file` and `ingested_at` | Which file, and which line in it, did this number come from? |
| **File** | `ops.file_manifest`: one row per file received, with its hash, status, schema notes, Parquet path and the run that loaded it | When did store S04's file for 12 August arrive, and why was it rejected? |
| **Model** | dbt's lineage graph (`lanka-pipeline dbt -- docs generate`, then `dbt docs serve`, or download the `dbt-docs-and-report` artifact from any CI run) | Which gold tables depend on `bronze.fx_rates`? |

Because the Parquet lake keeps every file as received, any table can be rebuilt from scratch, and an audit can
compare gold back to the original bytes using the file hash.

## Sensitive data

| Field | Class | Handling |
|---|---|---|
| Customer email | Direct identifier (PII) | Replaced at ingestion by `sha256(salt ‖ lower(trim(email)))`. The address is never written to the lake or the warehouse; a test checks that the Parquet file does not contain it. The salt (`PII_SALT`) is a secret kept outside the code, so the hash cannot be reversed with a dictionary of known emails |
| Customer id | Pseudonymous | Kept, so purchases can be linked to a member without knowing who the member is |
| Phone, name, address | Direct identifiers | Not collected: the loyalty export does not include them (data minimisation) |
| Raw landing files | Contain emails | Deleted after `LANDING_RETENTION_DAYS` (default 7) |
| API and dashboard | Aggregates only | They read the serving snapshot, which holds segment totals, never a customer id or hash. The snapshot's tables are fixed in code (`pipeline/serving.py`), and a test fails if any of them has a customer id or email column |

The simulated emails all use `example.com`, a domain reserved for documentation, so no real address can appear.
Sri Lanka's Personal Data Protection Act (No. 9 of 2022) expects pseudonymisation, purpose limitation and
retention limits of this kind.

## Access (how it maps to a production warehouse)

DuckDB is a single file, without users or roles, so access in this project is the file system's. On a
server warehouse the same layers map to roles:

| Role | bronze | silver | gold / ml | ops |
|---|---|---|---|---|
| `pipeline` (service account) | read/write | read/write | read/write | read/write |
| `analyst` | — | read | read | read |
| `data_scientist` | — | read | read (incl. `ml`) | — |
| `bi_service` | — | — | read | — |
| API and dashboard | — | — | — (serving snapshot only, read-only) | — |

```sql
-- example for Postgres / Snowflake-style grants
GRANT USAGE ON SCHEMA gold TO ROLE analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO ROLE analyst;
-- bronze holds data as received and stays with the pipeline
REVOKE ALL ON SCHEMA bronze FROM ROLE analyst;
```

The REST API can require an API key (`API_KEY`, sent as `X-API-Key`); `/health` stays open for monitoring.
In Docker the apps mount the data folder read-only.

Secrets (`PII_SALT`, `SLACK_WEBHOOK_URL`, `API_KEY`) come from environment variables: `.env` locally (git-ignored),
GitHub Actions secrets in CI, and an Airflow secrets backend or Kubernetes secrets in production.

## Ownership and documentation

* Each contract names an `owner` and a `version`; a change to a contract is a reviewed pull request.
* Every model and its important columns are described in `dbt/models/**/_*.yml`. `persist_docs` writes these
  descriptions into the warehouse as table and column comments, so they appear in any SQL client.
* [Data dictionary](data-dictionary.md) for the gold layer.
