"""ShipMetrics Monthly Delivery Delay Pipeline DAG (Airflow 3.4+)."""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

from ingestion.db import get_connection
from ingestion.loader import load_batch, verify_batch_manifest
from ingestion.publish import publish_marts
from ingestion.replay import generate_batches
from ingestion.validator import validate_batch

PROJECT_DIR = Path(os.getenv("SHIPMETRICS_PROJECT_DIR", "/opt/airflow/project"))
DEFAULT_SOURCE_DIR = Path(os.getenv("SHIPMETRICS_DATA_DIR", "/opt/airflow/project/data")) / "raw"
DEFAULT_LANDING_DIR = Path(os.getenv("SHIPMETRICS_DATA_DIR", "/opt/airflow/project/data")) / "landing"


def _resolve_batch_id(**context) -> str:
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    if conf.get("batch_id"):
        return str(conf["batch_id"])
    logical_date = context["logical_date"]
    return logical_date.strftime("%Y-%m")


def _resolve_paths(**context) -> tuple[Path, Path]:
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    src = Path(conf.get("source_dir") or DEFAULT_SOURCE_DIR)
    landing = Path(conf.get("landing_dir") or DEFAULT_LANDING_DIR)
    return src, landing


def task_generate_batch(**context) -> str:
    batch_id = _resolve_batch_id(**context)
    src, landing = _resolve_paths(**context)
    manifest_file = landing / batch_id / "manifest.json"
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    if not manifest_file.exists() or conf.get("force_regenerate", False):
        generate_batches(src, landing, months_filter=[batch_id])
    return batch_id


def task_check_manifest(**context) -> None:
    batch_id = _resolve_batch_id(**context)
    _, landing = _resolve_paths(**context)
    verify_batch_manifest(landing / batch_id)


def task_load_raw(**context) -> None:
    batch_id = _resolve_batch_id(**context)
    _, landing = _resolve_paths(**context)
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    ti = context["ti"]

    # Allows testing automated Airflow retry recovery on try_number == 1
    fail_table = None
    if conf.get("fail_once_on_table") and ti.try_number == 1:
        fail_table = str(conf["fail_once_on_table"])

    with get_connection() as conn:
        load_batch(
            conn,
            landing / batch_id,
            dag_id=context["dag"].dag_id,
            task_id=context["task"].task_id,
            simulate_failure_table=fail_table,
        )


def task_validate_batch(**context) -> None:
    batch_id = _resolve_batch_id(**context)
    with get_connection() as conn:
        validate_batch(
            conn,
            batch_id,
            dag_id=context["dag"].dag_id,
            task_id=context["task"].task_id,
        )


def task_publish_marts(**context) -> None:
    batch_id = _resolve_batch_id(**context)
    publish_marts(
        source_schema="marts_build",
        target_schema="marts",
        batch_id=batch_id,
        dag_id=context["dag"].dag_id,
        task_id=context["task"].task_id,
    )


default_args = {
    "owner": "shipmetrics",
    "retries": 2,
    "retry_delay": timedelta(seconds=5),
}

with DAG(
    dag_id="shipmetrics_monthly_pipeline",
    description="Generate/check monthly Olist batch, load raw, validate, build & test dbt, and publish marts.",
    start_date=datetime(2016, 9, 1),
    schedule="@monthly",
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["shipmetrics", "olist", "dbt"],
) as dag:
    generate = PythonOperator(task_id="generate", python_callable=task_generate_batch)
    check_manifest = PythonOperator(task_id="check_manifest", python_callable=task_check_manifest)
    load_raw = PythonOperator(task_id="load_raw", python_callable=task_load_raw)
    validate = PythonOperator(task_id="validate", python_callable=task_validate_batch)

    build_dbt = BashOperator(
        task_id="build_dbt",
        bash_command=(
            f"cd {PROJECT_DIR}/dbt && "
            "/home/airflow/dbt-venv/bin/dbt run --profiles-dir . --vars '{\"marts_schema\": \"marts_build\"}'"
        ),
    )

    test_dbt = BashOperator(
        task_id="test_dbt",
        bash_command=(
            f"cd {PROJECT_DIR}/dbt && "
            "/home/airflow/dbt-venv/bin/dbt test --profiles-dir . --vars '{\"marts_schema\": \"marts_build\"}'"
        ),
    )

    publish = PythonOperator(task_id="publish", python_callable=task_publish_marts)

    generate >> check_manifest >> load_raw >> validate >> build_dbt >> test_dbt >> publish
