from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from pymongo import MongoClient, ReplaceOne
from pymongo.collection import Collection

from pipeline.config import settings
from pipeline.models import IngestionPayload
from pipeline.schema_registry import (
    SUBJECT_BATCH,
    SUBJECT_SILVER,
    ValidationReport,
    registry,
)


def get_client() -> MongoClient:
    return MongoClient(settings.mongo_uri)


def get_db(client: MongoClient | None = None):
    mongo = client or get_client()
    return mongo[settings.mongo_db]


def validate_bronze_batch(payload: IngestionPayload) -> tuple[ValidationReport, list[ValidationReport]]:
    batch_dict = payload.model_dump(mode="json")
    batch_report = registry.validate(SUBJECT_BATCH, batch_dict)

    state_reports: list[ValidationReport] = []
    from pipeline.schema_registry import SUBJECT_STATE

    for state in payload.states:
        state_reports.append(registry.validate(SUBJECT_STATE, state))

    return batch_report, state_reports


def insert_bronze_batch(
    payload: IngestionPayload,
    *,
    run_id: str,
    dag_run_id: str | None = None,
    validation: dict[str, Any] | None = None,
) -> str:
    db = get_db()
    collection: Collection = db[settings.bronze_collection]
    document = {
        "_id": run_id,
        "run_id": run_id,
        "dag_run_id": dag_run_id,
        "layer": "bronze",
        "schema_subject": SUBJECT_BATCH,
        "schema_version": registry.get_schema(SUBJECT_BATCH).version,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "validation": validation,
        "payload": payload.model_dump(mode="json"),
    }
    collection.replace_one({"_id": run_id}, document, upsert=True)
    return run_id


def insert_silver_states(records: list[dict[str, Any]]) -> int:
    if not records:
        return 0
    db = get_db()
    collection: Collection = db[settings.silver_collection]
    operations = [
        ReplaceOne(
            {"icao24": doc["icao24"], "api_time": doc["api_time"]},
            doc,
            upsert=True,
        )
        for doc in records
    ]
    result = collection.bulk_write(operations, ordered=False)
    return result.upserted_count + result.modified_count + result.inserted_count


def new_run_id() -> str:
    return str(uuid4())
