.PHONY: up down logs test-pipeline mongo-shell

# Start Mongo + Airflow (from repo root)
up:
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f airflow

# One-shot pipeline (requires mongo running)
test-pipeline:
	PYTHONPATH=src MONGO_URI=mongodb://localhost:27017 python scripts/run_pipeline_local.py

mongo-shell:
	docker compose exec mongo mongosh opensky_de
