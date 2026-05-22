import json
from pathlib import Path

from pydantic import AliasChoices, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_REPO_ROOT = Path(__file__).resolve().parent.parent
_CREDENTIAL_FILENAMES = ("credentials.json", ".credentials.json")


def _load_opensky_credentials_file(path: Path) -> tuple[str | None, str | None]:
    data = json.loads(path.read_text())
    client_id = data.get("client_id") or data.get("clientId")
    client_secret = data.get("client_secret") or data.get("clientSecret")
    return client_id, client_secret


def _resolve_credentials_path(explicit: str | None) -> Path | None:
    if explicit:
        path = Path(explicit).expanduser()
        return path if path.is_file() else None
    for directory in (_REPO_ROOT, Path.cwd(), Path(__file__).resolve().parent):
        for name in _CREDENTIAL_FILENAMES:
            candidate = directory / name
            if candidate.is_file():
                return candidate
    return None


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    gcp_project_id: str | None = Field(
        default=None,
        validation_alias=AliasChoices("GCP_PROJECT_ID", "GOOGLE_CLOUD_PROJECT"),
    )

    opensky_api_base: str = "https://opensky-network.org/api"
    opensky_token_url: str = (
        "https://auth.opensky-network.org/auth/realms/opensky-network/"
        "protocol/openid-connect/token"
    )
    opensky_client_id: str | None = None
    opensky_client_secret: str | None = None
    opensky_credentials_path: str | None = Field(
        default=None,
        validation_alias="OPENSKY_CREDENTIALS_PATH",
    )

    pubsub_topic_id: str = "opensky-states"

    port: int = 8080

    @model_validator(mode="before")
    @classmethod
    def load_credentials_file(cls, data: object) -> object:
        if not isinstance(data, dict):
            return data
        if data.get("opensky_client_id") and data.get("opensky_client_secret"):
            return data
        path = _resolve_credentials_path(data.get("opensky_credentials_path"))
        if not path:
            return data
        client_id, client_secret = _load_opensky_credentials_file(path)
        if client_id and not data.get("opensky_client_id"):
            data["opensky_client_id"] = client_id
        if client_secret and not data.get("opensky_client_secret"):
            data["opensky_client_secret"] = client_secret
        return data

    @property
    def opensky_authenticated(self) -> bool:
        return bool(self.opensky_client_id and self.opensky_client_secret)

    @property
    def pubsub_topic_path(self) -> str:
        if not self.gcp_project_id:
            raise ValueError("GCP_PROJECT_ID is required to publish to Pub/Sub")
        return f"projects/{self.gcp_project_id}/topics/{self.pubsub_topic_id}"


settings = Settings()
