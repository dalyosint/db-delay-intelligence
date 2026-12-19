"""Monthly pipeline: archive month + weather -> Volume -> bronze (Databricks job) -> silver/gold (dbt).

Runs on the 3rd of each month for the previous month. Trigger it by hand with a "month" param
(YYYY-MM) to (re)load any month. Airflow only orchestrates: every step runs our own scripts
with the project's main .venv, so Airflow's dependencies never mix with dbt/Spark.
"""

from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, task

from orchestration.months import resolve_month

ROOT = os.environ.get("DB_PROJECT_ROOT", os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
PY = f"{ROOT}/.venv/bin/python"
BRONZE_JOB = os.environ.get("DATABRICKS_BRONZE_JOB_NAME", "bronze_stops")
MONTH = "{{ ti.xcom_pull(task_ids='resolve_month') }}"

with DAG(
    dag_id="db_monthly_pipeline",
    description="Deutsche Bahn archive month + weather: download, upload, bronze, dbt silver/gold",
    schedule="0 6 3 * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Berlin"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5), "cwd": ROOT},
    params={"month": Param("", type="string", description="YYYY-MM; empty = previous month")},
    tags=["db-delay", "v1"],
) as dag:

    @task
    def resolve_month_task(params=None, dag_run=None) -> str:
        month = resolve_month(params.get("month"), dag_run.run_after)
        print(f"processing month {month}")
        return month

    month = resolve_month_task.override(task_id="resolve_month")()

    download = BashOperator(
        task_id="download_month",
        bash_command=f"{PY} -m ingestion.download_archive --months {MONTH}",
        execution_timeout=timedelta(minutes=60),
    )
    upload = BashOperator(
        task_id="upload_to_volume",
        bash_command=f"{PY} -m ingestion.upload_to_volume --months {MONTH}",
        execution_timeout=timedelta(minutes=60),
    )
    bronze = BashOperator(
        task_id="bronze_job",
        bash_command=(
            f"{PY} -m orchestration.run_databricks_job --job-name {BRONZE_JOB} --param month={MONTH}"
        ),
        execution_timeout=timedelta(minutes=90),
    )
    weather = BashOperator(
        task_id="fetch_weather",
        # Top stations come from gold.dim_station of earlier runs; weather is fetched and uploaded.
        bash_command=f"{PY} -m ingestion.fetch_weather --months {MONTH}",
        execution_timeout=timedelta(minutes=30),
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{ROOT}/dbt/dbt.sh build",
        execution_timeout=timedelta(minutes=60),
    )

    month >> download >> upload >> bronze >> dbt_build
    month >> weather >> dbt_build
