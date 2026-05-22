"""
OpenSky ingestion DAG — local Airflow orchestration.

API -> fetch -> schema validation (mock registry) -> Mongo bronze -> transform -> Mongo silver
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from pipeline.tasks import (
    fetch_opensky,
    transform_and_load_silver,
    validate_and_load_bronze,
)

default_args = {
    "owner": "de-in-modern-ai",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _validate_and_load_bronze_task(**context: Any) -> dict:
    batch_json = context["ti"].xcom_pull(task_ids="fetch_opensky")
    return validate_and_load_bronze(batch_json, **context)


def _transform_and_load_silver_task(**context: Any) -> dict:
    ti = context["ti"]
    bronze_meta = ti.xcom_pull(task_ids="validate_and_load_bronze")
    batch_json = ti.xcom_pull(task_ids="fetch_opensky")
    return transform_and_load_silver(bronze_meta, batch_json, **context)


with DAG(
    dag_id="opensky_ingestion",
    description="Ingest OpenSky state vectors into MongoDB bronze and silver layers",
    default_args=default_args,
    schedule_interval=timedelta(minutes=10),
    start_date=datetime(2026, 5, 1),
    catchup=True,
    max_active_runs=1,
    tags=["opensky", "ingestion", "mongodb"],
) as dag:
    fetch = PythonOperator(
        task_id="fetch_opensky",
        python_callable=fetch_opensky,
    )

    bronze = PythonOperator(
        task_id="validate_and_load_bronze",
        python_callable=_validate_and_load_bronze_task,
    )

    silver = PythonOperator(
        task_id="transform_and_load_silver",
        python_callable=_transform_and_load_silver_task,
    )

    fetch >> bronze >> silver
