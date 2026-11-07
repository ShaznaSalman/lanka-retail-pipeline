"""
lanka_retail_daily: the nightly batch for the Lanka Retail store chain.

Runs at 02:00 Sri Lanka time, after the stores' nightly exports have landed, and processes the previous
business day:

    extract_apis -> simulate_store_exports -> ingest_files -> validate -> dbt_build -> post_load_checks
        -> train_model -> forecast_revenue -> publish_serving

train_model retrains weekly and only replaces the champion model if it beats the baseline in a rolling backtest.
publish_serving swaps in the read-only snapshot that the API and the dashboard read.

The task bodies live in the `pipeline` package (pipeline/tasks.py), so the DAG stays thin and the same steps can
be run and tested without Airflow. Every task records itself in ops.pipeline_runs; a failed task raises an alert
through the failure callback. History is loaded with `lanka-pipeline backfill`, not Airflow catch-up.
"""
from __future__ import annotations

from datetime import date, timedelta

import pendulum

try:                                        # Airflow 3
    from airflow.sdk import dag, get_current_context, task
except ImportError:                         # Airflow 2.x
    from airflow.decorators import dag, task
    from airflow.operators.python import get_current_context

COLOMBO = pendulum.timezone("Asia/Colombo")


def _business_date() -> date:
    """The run at 02:00 on day D processes business day D-1."""
    ctx = get_current_context()
    return (ctx["logical_date"].astimezone(COLOMBO) - timedelta(days=1)).date()


def _run_id() -> str:
    return "airflow__" + get_current_context()["run_id"]


def _on_failure(context) -> None:
    """Record a critical alert (and post to Slack if configured) when a task fails for good."""
    from pipeline.alerts import raise_alert
    from pipeline.config import get_settings
    from pipeline.warehouse import connect

    ti = context["task_instance"]
    try:
        with connect(get_settings()) as con:
            raise_alert(get_settings(), con, "airflow__" + context["run_id"], "critical",
                        f"Airflow task {ti.dag_id}.{ti.task_id} failed",
                        f"try {ti.try_number}; error: {context.get('exception')}")
    except Exception:                       # never let the callback hide the original failure
        pass


default_args = {
    "owner": "retail-data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": _on_failure,
}


@dag(
    dag_id="lanka_retail_daily",
    description="Store files + FX + weather -> bronze -> silver -> gold, with data-quality checks",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2025, 1, 2, tz=COLOMBO),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["retail", "duckdb", "dbt"],
    doc_md=__doc__,
)
def lanka_retail_daily():
    @task
    def extract_apis() -> dict:
        from pipeline import tasks
        return tasks.extract_apis(_business_date(), _run_id())

    @task
    def simulate_store_exports() -> dict:
        from pipeline import tasks
        return tasks.simulate_store_exports(_business_date(), _run_id())

    @task
    def ingest_files() -> dict:
        from pipeline import tasks
        return tasks.ingest_files(_business_date(), _run_id())

    @task
    def validate() -> dict:
        from pipeline import tasks
        return tasks.validate(_business_date(), _run_id())

    @task(retries=1)
    def dbt_build() -> dict:
        from pipeline import tasks
        return tasks.dbt_build(_business_date(), _run_id())

    @task
    def post_load_checks() -> dict:
        from pipeline import tasks
        return tasks.post_load_checks(_business_date(), _run_id())

    @task(execution_timeout=timedelta(minutes=20))
    def train_model() -> dict:
        from pipeline import tasks
        return tasks.train_model(_business_date(), _run_id())

    @task
    def forecast_revenue() -> dict:
        from pipeline import tasks
        return tasks.forecast_revenue(_business_date(), _run_id())

    @task
    def publish_serving() -> dict:
        from pipeline import tasks
        return tasks.publish_serving(_business_date(), _run_id())

    (extract_apis() >> simulate_store_exports() >> ingest_files() >> validate() >> dbt_build()
     >> post_load_checks() >> train_model() >> forecast_revenue() >> publish_serving())


lanka_retail_daily()
