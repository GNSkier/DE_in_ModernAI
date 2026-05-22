from datetime import datetime, timedelta
from typing import Any

import httpx

from config import settings
from models import IngestionPayload, normalize_state_vector

TOKEN_REFRESH_MARGIN_SECONDS = 30


class OpenSkyRateLimitError(Exception):
    def __init__(self, retry_after_seconds: int | None):
        self.retry_after_seconds = retry_after_seconds
        super().__init__(
            f"OpenSky rate limit exceeded"
            + (f"; retry after {retry_after_seconds}s" if retry_after_seconds else "")
        )


class OpenSkyTokenManager:
    def __init__(self, client: httpx.AsyncClient):
        self._client = client
        self._token: str | None = None
        self._expires_at: datetime | None = None

    async def headers(self) -> dict[str, str]:
        if not settings.opensky_authenticated:
            return {}
        token = await self._get_token()
        return {"Authorization": f"Bearer {token}"}

    async def _get_token(self) -> str:
        if (
            self._token
            and self._expires_at
            and datetime.now() < self._expires_at
        ):
            return self._token
        return await self._refresh()

    async def _refresh(self) -> str:
        response = await self._client.post(
            settings.opensky_token_url,
            data={
                "grant_type": "client_credentials",
                "client_id": settings.opensky_client_id,
                "client_secret": settings.opensky_client_secret,
            },
        )
        response.raise_for_status()
        data = response.json()
        self._token = data["access_token"]
        expires_in = int(data.get("expires_in", 1800))
        self._expires_at = datetime.now() + timedelta(
            seconds=expires_in - TOKEN_REFRESH_MARGIN_SECONDS
        )
        return self._token


class OpenSkyClient:
    def __init__(self, http_client: httpx.AsyncClient):
        self._http = http_client
        self._tokens = OpenSkyTokenManager(http_client)

    async def fetch_states_all(
        self,
        *,
        lamin: float | None = None,
        lomin: float | None = None,
        lamax: float | None = None,
        lomax: float | None = None,
        extended: bool = False,
    ) -> IngestionPayload:
        params: dict[str, str | int | float] = {}
        bbox = (lamin, lomin, lamax, lomax)
        if any(bbox):
            if not all(bbox):
                raise ValueError(
                    "Bounding box requires all of lamin, lomin, lamax, lomax"
                )
            params.update(
                {"lamin": lamin, "lomin": lomin, "lamax": lamax, "lomax": lomax}
            )
        if extended:
            params["extended"] = 1

        url = f"{settings.opensky_api_base.rstrip('/')}/states/all"
        response = await self._http.get(
            url,
            params=params or None,
            headers=await self._tokens.headers(),
            timeout=30.0,
        )

        if response.status_code == 429:
            retry_after = response.headers.get("X-Rate-Limit-Retry-After-Seconds")
            raise OpenSkyRateLimitError(
                int(retry_after) if retry_after and retry_after.isdigit() else None
            )
        response.raise_for_status()

        body: dict[str, Any] = response.json()
        raw_states = body.get("states") or []
        states = [normalize_state_vector(row) for row in raw_states]

        return IngestionPayload(
            api_time=int(body["time"]),
            state_count=len(states),
            states=states,
        )
