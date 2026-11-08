# Shortcuts. On Windows without make, run the commands after the colon lines directly.
.PHONY: install test lint run backfill status docs api dashboard train airflow clean

install:
	pip install -r requirements/dev.txt && pip install --no-deps -e .

lint:
	ruff check .

test:
	pytest

backfill:
	lanka-pipeline backfill --start 2025-01-01

run:
	lanka-pipeline run

status:
	lanka-pipeline status

docs:
	lanka-pipeline dbt -- docs generate && cd dbt && dbt docs serve --profiles-dir .

demo:
	PIPELINE_OFFLINE=1 PIPELINE_DATA_DIR=data/demo DUCKDB_PATH=data/demo/warehouse.duckdb \
	  lanka-pipeline backfill --start 2025-01-01 --end 2025-01-31

api:
	uvicorn api.main:app --reload

dashboard:
	streamlit run dashboard/app.py

train:
	lanka-pipeline train

airflow:
	docker compose up --build

clean:
	rm -rf data dbt/target dbt/logs
