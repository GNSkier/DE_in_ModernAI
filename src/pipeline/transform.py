from datetime import datetime, timezone
from typing import Any

from pipeline.models import IngestionPayload
from pipeline.schema_registry import SUBJECT_SILVER, registry


MPS_TO_KNOTS = 1.94384
METERS_TO_FEET = 3.28084


def _meters_to_feet(value: float | None) -> float | None:
    if value is None:
        return None
    return round(value * METERS_TO_FEET, 2)


def _mps_to_knots(value: float | None) -> float | None:
    if value is None:
        return None
    return round(value * MPS_TO_KNOTS, 2)


def transform_state(state: dict[str, Any], *, run_id: str, api_time: int) -> dict[str, Any]:
    return {
        "icao24": state["icao24"],
        "api_time": api_time,
        "last_contact": state["last_contact"],
        "callsign": state.get("callsign"),
        "origin_country": state.get("origin_country"),
        "latitude": state.get("latitude"),
        "longitude": state.get("longitude"),
        "baro_altitude_m": state.get("baro_altitude"),
        "geo_altitude_m": state.get("geo_altitude"),
        "baro_altitude_ft": _meters_to_feet(state.get("baro_altitude")),
        "velocity_mps": state.get("velocity"),
        "velocity_knots": _mps_to_knots(state.get("velocity")),
        "true_track_deg": state.get("true_track"),
        "vertical_rate_mps": state.get("vertical_rate"),
        "on_ground": bool(state.get("on_ground")),
        "squawk": state.get("squawk"),
        "position_source": state.get("position_source"),
        "category": state.get("category"),
        "run_id": run_id,
        "transformed_at": datetime.now(timezone.utc).isoformat(),
        "layer": "silver",
    }


def transform_batch_to_silver(payload: IngestionPayload, run_id: str) -> list[dict[str, Any]]:
    silver_records = [
        transform_state(state, run_id=run_id, api_time=payload.api_time)
        for state in payload.states
    ]
    invalid: list[str] = []
    for record in silver_records:
        report = registry.validate(SUBJECT_SILVER, record)
        if not report.valid:
            invalid.extend(report.errors[:3])
    if invalid:
        sample = invalid[:5]
        raise ValueError(f"Silver schema validation failed: {sample}")
    return silver_records
