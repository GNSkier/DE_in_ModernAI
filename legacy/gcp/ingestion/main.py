from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

from config import settings
from opensky_client import OpenSkyClient, OpenSkyRateLimitError
from pubsub_publisher import PubSubPublisher

http_client: httpx.AsyncClient | None = None
opensky_client: OpenSkyClient | None = None
_publisher: PubSubPublisher | None = None


def get_publisher() -> PubSubPublisher:
    global _publisher
    if _publisher is None:
        _publisher = PubSubPublisher()
    return _publisher


@asynccontextmanager
async def lifespan(_: FastAPI):
    global http_client, opensky_client
    http_client = httpx.AsyncClient()
    opensky_client = OpenSkyClient(http_client)
    yield
    await http_client.aclose()


app = FastAPI(
    title="OpenSky Ingestion",
    description="Fetches aircraft state vectors from OpenSky and publishes to Pub/Sub.",
    lifespan=lifespan,
)


@app.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "opensky_authenticated": settings.opensky_authenticated,
        "pubsub_topic": settings.pubsub_topic_path if settings.gcp_project_id else None,
    }


@app.post("/ingest")
async def ingest(
    lamin: Annotated[float | None, Query()] = None,
    lomin: Annotated[float | None, Query()] = None,
    lamax: Annotated[float | None, Query()] = None,
    lomax: Annotated[float | None, Query()] = None,
    extended: Annotated[bool, Query()] = False,
    dry_run: Annotated[bool, Query()] = False,
) -> JSONResponse:
    if opensky_client is None:
        raise HTTPException(status_code=503, detail="Service not initialized")

    try:
        payload = await opensky_client.fetch_states_all(
            lamin=lamin,
            lomin=lomin,
            lamax=lamax,
            lomax=lomax,
            extended=extended,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except OpenSkyRateLimitError as exc:
        headers = {}
        if exc.retry_after_seconds is not None:
            headers["Retry-After"] = str(exc.retry_after_seconds)
        raise HTTPException(
            status_code=429,
            detail="OpenSky rate limit exceeded",
            headers=headers,
        ) from exc
    except httpx.HTTPStatusError as exc:
        raise HTTPException(
            status_code=502,
            detail=f"OpenSky API error: {exc.response.status_code}",
        ) from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail="OpenSky API unreachable") from exc

    if dry_run:
        return JSONResponse(
            {
                "published": False,
                "dry_run": True,
                "message": PubSubPublisher.preview_message(payload),
            }
        )

    try:
        message_id = get_publisher().publish(payload)
    except ValueError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail="Failed to publish to Pub/Sub",
        ) from exc

    return JSONResponse(
        {
            "published": True,
            "message_id": message_id,
            "topic": settings.pubsub_topic_path,
            "summary": PubSubPublisher.preview_message(payload),
        }
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=settings.port, reload=False)
