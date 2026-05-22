"""
Airflow-callable task functions for the OpenSky pipeline.

Flow: fetch API -> validate (mock schema registry) -> bronze Mongo -> transform -> silver Mongo
"""

from __future__ import annotations

from typing import Any

from pipeline.models import IngestionPayload
from pipeline.mongo_store import (
    insert_bronze_batch,
    insert_silver_states,
    new_run_id,
    validate_bronze_batch,
)
from pipeline.opensky_client import OpenSkyRateLimitError, fetch_states_all_sync
from pipeline.schema_registry import SUBJECT_BATCH, SUBJECT_STATE
from pipeline.transform import transform_batch_to_silver


def fetch_opensky(**_: Any) -> dict:
    payload = fetch_states_all_sync()
    return payload.model_dump(mode="json")


def validate_and_load_bronze(batch_json: dict, **context: Any) -> dict:
    payload = IngestionPayload.model_validate(batch_json)
    batch_report, state_reports = validate_bronze_batch(payload)

    failed_states = sum(1 for r in state_reports if not r.valid)
    if not batch_report.valid:
        raise ValueError(
            f"Batch schema validation failed ({SUBJECT_BATCH}): {batch_report.errors[:5]}"
        )
    if failed_states:
        raise ValueError(
            f"{failed_states} states failed {SUBJECT_STATE} validation"
        )

    run_id = new_run_id()
    dag_run = context.get("dag_run")
    dag_run_id = dag_run.run_id if dag_run else None

    validation_summary = {
        "batch": {
            "subject": batch_report.subject,
            "version": batch_report.version,
            "valid": batch_report.valid,
        },
        "states_checked": len(state_reports),
        "states_valid": len(state_reports) - failed_states,
    }

    insert_bronze_batch(
        payload,
        run_id=run_id,
        dag_run_id=dag_run_id,
        validation=validation_summary,
    )

    return {"run_id": run_id, "state_count": payload.state_count, "api_time": payload.api_time}


def transform_and_load_silver(bronze_meta: dict, batch_json: dict, **_: Any) -> dict:
    payload = IngestionPayload.model_validate(batch_json)
    run_id = bronze_meta["run_id"]
    silver_records = transform_batch_to_silver(payload, run_id=run_id)
    written = insert_silver_states(silver_records)
    return {
        "run_id": run_id,
        "silver_records": len(silver_records),
        "silver_written": written,
    }
