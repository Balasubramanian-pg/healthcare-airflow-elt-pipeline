.PHONY: install lint format test pipeline pipeline-offline export serve docker-build docker-up docker-down clean

PYTHON ?= python3

install:
	uv pip install -e ".[all]"

lint:
	ruff check src tests dags
	ruff format --check src tests dags

format:
	ruff check --fix src tests dags
	ruff format src tests dags

test:
	pytest

pipeline:
	healthcare-elt run

pipeline-offline:
	ALLOW_MOCK_FALLBACK=true healthcare-elt run

export:
	healthcare-elt export

serve:
	healthcare-elt serve --reload

docker-build:
	docker build -f docker/Dockerfile --target pipeline -t healthcare-elt-pipeline:2.0.0 .
	docker build -f docker/Dockerfile --target api -t healthcare-elt-api:2.0.0 .

docker-build-airflow:
	docker build -f docker/Dockerfile --target airflow -t healthcare-elt-airflow:2.0.0 .

docker-up:
	docker compose up -d --build

docker-down:
	docker compose down

clean:
	rm -rf dist build *.egg-info src/*.egg-info .pytest_cache .ruff_cache
	rm -rf data/bronze data/warehouse data/snapshots data/exports
