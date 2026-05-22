# DE_in_ModernAI

Data engineering demo: **OpenSky API → Airflow (batch) → schema validation → MongoDB bronze → transform → MongoDB silver**. Runs fully local — no GCP credits required.

## Architecture

```mermaid
flowchart LR
  API[OpenSky REST API] --> AF[Airflow DAG every 10 min]
  AF --> VAL[Mock Schema Registry]
  VAL --> BR[(MongoDB bronze)]
  BR --> TX[Transform]
  TX --> SV[(MongoDB silver)]
```

| Stage | Collection | Contents |
|-------|------------|----------|
| **Bronze** | `bronze_ingestion_batches` | Validated raw batch per run (`payload` + metadata) |
| **Silver** | `silver_aircraft_states` | Cleaned docs keyed by `icao24` + `api_time` |

**Mock Schema Registry** — JSON Schemas in [`config/schemas/`](config/schemas/) mirror Kafka/Confluent subjects; records are validated before each Mongo write.

## Repository layout

```
DE_in_ModernAI/
├── src/pipeline/              # Core Python package (fetch, validate, Mongo, transform)
├── config/schemas/            # Schema registry subject definitions
├── deploy/
│   ├── docker/                # docker-compose (Mongo + Airflow)
│   └── airflow/dags/          # DAG definitions
├── scripts/                   # Local smoke tests
├── legacy/gcp/                # Optional Cloud Run + Pub/Sub prototype
├── credentials.json           # OpenSky OAuth2 (gitignored, repo root)
├── docker-compose.yml         # Wrapper → deploy/docker/
├── requirements.txt
└── Makefile
```

| Path | Purpose |
|------|---------|
| [`src/pipeline/`](src/pipeline/) | Business logic shared by Airflow and scripts |
| [`deploy/docker/docker-compose.yml`](deploy/docker/docker-compose.yml) | Infrastructure for local deployment |
| [`deploy/airflow/dags/opensky_pipeline.py`](deploy/airflow/dags/opensky_pipeline.py) | Scheduled orchestration |
| [`config/schemas/`](config/schemas/) | Bronze/silver JSON Schema contracts |

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- OpenSky API client in **`credentials.json`** at repo root:

```json
{ "clientId": "YOUR_ID", "clientSecret": "YOUR_SECRET" }
```

Create at [OpenSky Account → API clients](https://opensky-network.org/my-opensky/account).

## Quick start (Docker — recommended)

```bash
# From repo root
docker compose up -d

# Airflow UI: http://localhost:8080
# Login: admin / admin

# Unpause DAG "opensky_ingestion" in the UI (or leave unpaused if already active)
```

**Makefile shortcuts:**

```bash
make up              # docker compose up -d
make logs            # follow Airflow logs
make mongo-shell     # mongosh opensky_de
make test-pipeline   # one-shot run without Airflow (mongo must be up)
```

## Airflow schedule & catchup

Configured in [`deploy/airflow/dags/opensky_pipeline.py`](deploy/airflow/dags/opensky_pipeline.py):

| Setting | Value |
|---------|--------|
| **Schedule** | Every **10 minutes** |
| **Catchup** | **`True`** — creates missed DAG runs from `start_date` forward when the scheduler starts |
| **Start date** | `2026-05-01` (bounds how far back fill runs) |
| **max_active_runs** | `1` — one concurrent DAG run (avoids overlapping backfills) |
| **Retries** | 1 task retry, 2-minute delay |

**Catchup note:** With `catchup=True`, the first time the DAG is enabled Airflow will schedule all interval slots between `start_date` and now. That can mean many runs and many OpenSky API calls. Set `start_date` close to your go-live date, or temporarily set `catchup=False`, to limit backfill. Respect [OpenSky rate limits](https://openskynetwork.github.io/opensky-api/rest.html#limitations).

## MongoDB setup

| Item | Value |
|------|--------|
| **Image** | `mongo:7` (Docker) |
| **Host port** | `27017` |
| **Auth** | None (local dev) |
| **Persistence** | Docker volume `mongo_data` |
| **Database** | `opensky_de` |
| **URI (host)** | `mongodb://localhost:27017` |
| **URI (Airflow container)** | `mongodb://mongo:27017` |

**Inspect data:**

```bash
docker compose exec mongo mongosh opensky_de --eval '
  print("bronze", db.bronze_ingestion_batches.countDocuments());
  print("silver", db.silver_aircraft_states.countDocuments());
'
```

## Pipeline without Airflow

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
docker compose up mongo -d

export PYTHONPATH=src
export MONGO_URI=mongodb://localhost:27017
python scripts/run_pipeline_local.py
```

## Local Airflow (no Docker for Airflow)

```bash
pip install "apache-airflow==2.10.4" -r requirements.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.12.txt

export AIRFLOW_HOME=./airflow_home
export PYTHONPATH=$(pwd)/src
airflow db migrate
airflow users create --username admin --password admin \
  --firstname Admin --lastname User --role Admin --email admin@example.com

cp -r deploy/airflow/dags/* "$AIRFLOW_HOME/dags/"
airflow standalone
```

## DAG tasks

1. **fetch_opensky** — `GET /states/all`, normalize fields  
2. **validate_and_load_bronze** — schema check → `bronze_ingestion_batches`  
3. **transform_and_load_silver** — enrich + validate → `silver_aircraft_states`  

Task code lives in [`src/pipeline/tasks.py`](src/pipeline/tasks.py).

## Customization

| Goal | Location |
|------|----------|
| API field mapping | `src/pipeline/models.py` → `STATE_VECTOR_FIELDS` |
| Schema contracts | `config/schemas/*.json` |
| Silver transforms | `src/pipeline/transform.py` |
| Mongo DB / collections | `src/pipeline/config.py` or `MONGO_URI`, `MONGO_DB` |
| Schedule / catchup | `deploy/airflow/dags/opensky_pipeline.py` |
| Docker services | `deploy/docker/docker-compose.yml` |

## Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `MONGO_URI` | `mongodb://localhost:27017` | MongoDB connection |
| `MONGO_DB` | `opensky_de` | Database name |
| `PYTHONPATH` | — | Set to `src` for local runs |
| `OPENSKY_CLIENT_ID` / `SECRET` | from `credentials.json` | OAuth2 (optional override) |

Copy [`.env.example`](.env.example) to `.env` if you prefer file-based config.

## Legacy GCP

Optional Cloud Run + Pub/Sub code is under [`legacy/gcp/`](legacy/gcp/). Not used by the course pipeline.

## Roadmap

- [x] OpenSky ingestion  
- [x] Mock schema registry  
- [x] MongoDB bronze / silver  
- [x] Airflow DAG with catchup  
- [ ] Silver task: read bronze from Mongo by `run_id` only (smaller XCom)  
- [ ] Gold aggregates / data quality checks  
