#!/usr/bin/env python3
"""Run the full pipeline once without Airflow (smoke test)."""

import json
import sys
from pathlib import Path

# Allow `from pipeline...` when run from repo root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from pipeline.tasks import fetch_opensky, transform_and_load_silver, validate_and_load_bronze


def main() -> int:
    batch = fetch_opensky()
    print(f"Fetched {batch['state_count']} aircraft (api_time={batch['api_time']})")

    bronze_meta = validate_and_load_bronze(batch, dag_run=None)
    print(f"Bronze loaded: run_id={bronze_meta['run_id']}")

    silver_meta = transform_and_load_silver(bronze_meta, batch)
    print(json.dumps(silver_meta, indent=2))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"Pipeline failed: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc
