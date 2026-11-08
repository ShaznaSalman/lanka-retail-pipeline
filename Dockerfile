# Airflow image with the pipeline package installed and dbt in a separate virtual environment.
FROM apache/airflow:3.4.0-python3.12

ARG AIRFLOW_VERSION=3.4.0

# dbt in its own venv: Airflow's dependency constraints and dbt's are managed independently
USER root
COPY requirements/dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
    && chown -R airflow: /opt/dbt-venv
USER airflow

# the pipeline package, installed next to Airflow (pinning Airflow so pip cannot change it)
COPY --chown=airflow:root pyproject.toml README.md /home/airflow/pipeline-src/
COPY --chown=airflow:root pipeline /home/airflow/pipeline-src/pipeline
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" duckdb==2.0.1 scikit-learn==1.9.1 joblib==1.6.0 \
    && pip install --no-cache-dir --no-deps /home/airflow/pipeline-src \
    && rm -rf /home/airflow/pipeline-src

COPY --chown=airflow:root dbt /opt/airflow/dbt
COPY --chown=airflow:root airflow/dags /opt/airflow/dags
COPY --chown=airflow:root tests/fixtures /opt/airflow/fixtures

ENV DBT_BIN=/opt/dbt-venv/bin/dbt \
    DBT_PROJECT_DIR=/opt/airflow/dbt \
    PIPELINE_DATA_DIR=/opt/airflow/data \
    DUCKDB_PATH=/opt/airflow/data/warehouse/lanka_retail.duckdb \
    PIPELINE_FIXTURES_DIR=/opt/airflow/fixtures \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW__CORE__DEFAULT_TIMEZONE=Asia/Colombo

# fail the build if dbt cannot parse the project
RUN mkdir -p /opt/airflow/data && cd /opt/airflow/dbt && DBT_PROFILES_DIR=. $DBT_BIN parse --quiet
