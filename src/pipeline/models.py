from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, Field

STATE_VECTOR_FIELDS = (
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "sensors",
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
    "category",
)


def normalize_state_vector(raw: list[Any]) -> dict[str, Any]:
    values = dict(zip(STATE_VECTOR_FIELDS, raw, strict=False))
    if values.get("callsign"):
        values["callsign"] = str(values["callsign"]).strip()
    return values


class IngestionPayload(BaseModel):
    source: str = "opensky"
    endpoint: str = "states/all"
    fetched_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    api_time: int
    state_count: int
    states: list[dict[str, Any]]
