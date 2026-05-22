#!/usr/bin/env python3
"""Quick OpenSky REST API smoke test using credentials.json."""

import asyncio
import json
import sys

import httpx

from config import _resolve_credentials_path, settings
from opensky_client import OpenSkyClient


async def main() -> int:
    creds_path = _resolve_credentials_path(settings.opensky_credentials_path)
    print(f"Credentials file: {creds_path or '(not found)'}")
    print(f"Authenticated: {settings.opensky_authenticated}")

    async with httpx.AsyncClient() as client:
        payload = await OpenSkyClient(client).fetch_states_all()

    sample = payload.states[:2]
    print(json.dumps(
        {
            "api_time": payload.api_time,
            "state_count": payload.state_count,
            "sample_states": sample,
        },
        indent=2,
        default=str,
    ))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except httpx.HTTPStatusError as exc:
        print(f"HTTP error: {exc.response.status_code}", file=sys.stderr)
        raise SystemExit(1) from exc
    except httpx.HTTPError as exc:
        print(f"Request failed: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
