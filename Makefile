SHELL := /bin/bash
COMPOSE := docker compose
DBT := /opt/venvs/dbt/bin/dbt
IN_SCHEDULER := $(COMPOSE) exec -T airflow-scheduler
VENV := .venv/bin
DBT_VENV := .venv-dbt/bin

.DEFAULT_GOAL := help
.PHONY: help up up-core up-orch up-dash tools down reset logs status dev lint test test-dags \
        dbt-ci fixtures dbt-build dbt-docs preview backfill check-idempotency benchmark

help: ## list all targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed 's/:.*## /\t/' | expand -t 22

.env:
	@echo "Missing .env. Run: cp .env.example .env, then set WIKI_USER_AGENT" && exit 1

up: .env ## start everything
	$(COMPOSE) --profile core --profile orch --profile dash up -d --build
up-core: .env ## kafka, seaweedfs, producer, spark-stream
	$(COMPOSE) --profile core up -d --build
up-orch: .env ## postgres + airflow
	$(COMPOSE) --profile orch up -d --build
up-dash: .env ## dashboard
	$(COMPOSE) --profile dash up -d --build
tools: .env ## kafka-ui on :8085
	$(COMPOSE) --profile tools up -d
down: ## stop everything, keep data
	$(COMPOSE) --profile '*' down
reset: ## stop and DELETE all data (asks first)
	@scripts/reset.sh
logs: ## follow one service: make logs s=producer
	$(COMPOSE) logs -f --tail 100 $(s)
status: ## health, lag, row counts per layer
	@scripts/status.sh

dev: ## create the two local virtualenvs used by the tests
	python3.11 -m venv .venv && $(VENV)/pip install -q -r requirements-dev.txt
	python3.11 -m venv .venv-dbt && $(DBT_VENV)/pip install -q -r airflow/requirements-dbt.txt \
		-r dashboard/requirements.txt pytest==9.2.0
lint:
	$(VENV)/ruff check . && $(VENV)/ruff format --check .
dbt-ci: ## dbt build on the fixtures, no Docker needed
	cd dbt/wiki_lakehouse && DBT_PROFILES_DIR=. ../../$(DBT_VENV)/dbt build --target ci
test: lint dbt-ci ## ruff + pytest + dbt build on fixtures
	$(VENV)/python -m pytest producer/tests spark/tests
	$(DBT_VENV)/python -m pytest dashboard/tests
test-dags: ## DAG tests inside the Airflow image
	$(COMPOSE) --profile orch run --rm --no-deps -v ./airflow/tests:/opt/airflow/tests:ro airflow-scheduler \
		bash -c "pip install -q pytest==9.2.0 && python -m pytest -p no:cacheprovider /opt/airflow/tests"
fixtures: ## regenerate the synthetic CI sample
	$(VENV)/python scripts/make_fixtures.py

dbt-build: ## run dbt against the local warehouse
	$(IN_SCHEDULER) bash -c "cd /opt/dbt && $(DBT) build --target dev"
dbt-docs: ## generate dbt docs into ./data/dbt-docs
	$(IN_SCHEDULER) bash -c "cd /opt/dbt && $(DBT) docs generate --static --target dev"
	mkdir -p data/dbt-docs
	$(COMPOSE) cp airflow-scheduler:/opt/warehouse/dbt_target/static_index.html data/dbt-docs/index.html
preview: ## build and publish gold including today's unfinished day
	$(IN_SCHEDULER) bash -c "cd /opt/dbt && $(DBT) build --target dev --vars '{include_today: true}' \
		&& cp \$$WAREHOUSE_PATH \$$WAREHOUSE_SERVING_PATH.tmp \
		&& mv -f \$$WAREHOUSE_SERVING_PATH.tmp \$$WAREHOUSE_SERVING_PATH"
backfill: ## make backfill START=2026-12-20 END=2026-12-22
	@scripts/backfill.sh "$(START)" "$(END)"
check-idempotency: ## run the same backfill twice and compare gold
	@scripts/check_idempotency.sh "$(START)" "$(END)"
benchmark: ## measure and write docs/benchmarks.md
	mkdir -p data
	$(IN_SCHEDULER) /opt/venvs/dbt/bin/python /opt/scripts/benchmark/run.py > data/benchmarks.tmp
	mv data/benchmarks.tmp docs/benchmarks.md
