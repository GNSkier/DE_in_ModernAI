import json

from google.cloud import pubsub_v1

from config import settings
from models import IngestionPayload


class PubSubPublisher:
    def __init__(self) -> None:
        self._client = pubsub_v1.PublisherClient()
        self._topic_path = settings.pubsub_topic_path

    def publish(self, payload: IngestionPayload) -> str:
        data = payload.model_dump_json().encode("utf-8")
        attributes = {
            "source": payload.source,
            "endpoint": payload.endpoint,
            "api_time": str(payload.api_time),
            "state_count": str(payload.state_count),
        }
        future = self._client.publish(
            self._topic_path,
            data=data,
            **{k: str(v) for k, v in attributes.items()},
        )
        return future.result()

    @staticmethod
    def preview_message(payload: IngestionPayload, max_bytes: int = 512) -> dict:
        """Small summary for API responses without dumping full state lists."""
        raw = json.loads(payload.model_dump_json())
        states = raw.pop("states", [])
        raw["states_preview"] = states[:3]
        raw["states_truncated"] = max(0, len(states) - 3)
        encoded = json.dumps(raw).encode("utf-8")
        if len(encoded) > max_bytes:
            raw.pop("states_preview", None)
            raw["note"] = "Preview omitted; message published in full to Pub/Sub"
        return raw
