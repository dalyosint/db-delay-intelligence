"""Airflow DAG checks. Skipped in the main venv (no Airflow); CI runs them in the Airflow venv."""

from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")  # our ./airflow folder shadows a bare "airflow"

from airflow.dag_processing.dagbag import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_monthly_pipeline_shape(dagbag):
    dag = dagbag.dags.get("db_monthly_pipeline")  # no metadata DB needed
    assert dag is not None
    order = ["resolve_month", "download_month", "upload_to_volume", "bronze_job", "dbt_build"]
    assert set(dag.task_ids) == set(order) | {"fetch_weather"}
    for upstream, downstream in zip(order, order[1:], strict=False):
        assert downstream in dag.get_task(upstream).downstream_task_ids
    assert dag.get_task("fetch_weather").upstream_task_ids == {"resolve_month"}
    assert dag.get_task("dbt_build").upstream_task_ids == {"bronze_job", "fetch_weather"}
    assert dag.max_active_runs == 1
