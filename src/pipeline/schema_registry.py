"""
Mock Confluent-style schema registry backed by JSON Schema files in /schemas.

Students can register subjects, version schemas, and validate records before bronze load.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import jsonschema
from jsonschema import Draft202012Validator

from pipeline.config import SCHEMAS_DIR


@dataclass(frozen=True)
class SchemaVersion:
    subject: str
    version: int
    schema: dict
    path: Path


@dataclass
class ValidationReport:
    subject: str
    version: int
    valid: bool
    errors: list[str]


class MockSchemaRegistry:
    """File-based schema registry (Kafka Schema Registry API shape, simplified)."""

    def __init__(self, schemas_dir: Path = SCHEMAS_DIR) -> None:
        self._schemas_dir = schemas_dir
        self._cache: dict[tuple[str, int], SchemaVersion] = {}
        self._discover()

    def _discover(self) -> None:
        for path in sorted(self._schemas_dir.glob("*.json")):
            schema = json.loads(path.read_text())
            subject = schema.get("$id") or path.stem
            version = self._parse_version(path.stem)
            self._cache[(subject, version)] = SchemaVersion(
                subject=subject,
                version=version,
                schema=schema,
                path=path,
            )

    @staticmethod
    def _parse_version(stem: str) -> int:
        if ".v" in stem:
            return int(stem.rsplit(".v", 1)[-1])
        return 1

    def list_subjects(self) -> list[str]:
        return sorted({subject for subject, _ in self._cache})

    def get_schema(self, subject: str, version: int | str = "latest") -> SchemaVersion:
        if version == "latest":
            matches = [sv for (s, _), sv in self._cache.items() if s == subject]
            if not matches:
                raise KeyError(f"Unknown subject: {subject}")
            return max(matches, key=lambda sv: sv.version)
        key = (subject, int(version))
        if key not in self._cache:
            raise KeyError(f"Unknown subject/version: {subject} v{version}")
        return self._cache[key]

    def validate(self, subject: str, record: dict, version: int | str = "latest") -> ValidationReport:
        schema_version = self.get_schema(subject, version)
        validator = Draft202012Validator(schema_version.schema)
        errors = sorted(
            {f"{'.'.join(str(p) for p in err.path) or '$'}: {err.message}" for err in validator.iter_errors(record)},
            key=str,
        )
        return ValidationReport(
            subject=subject,
            version=schema_version.version,
            valid=not errors,
            errors=errors,
        )


# Canonical subjects for this course pipeline
SUBJECT_BATCH = "opensky.ingestion.batch.v1"
SUBJECT_STATE = "opensky.state_vector.v1"
SUBJECT_SILVER = "opensky.aircraft_state.silver.v1"

registry = MockSchemaRegistry()
