# One place for every command. `make setup` then `make pipeline`.
VENV ?= .venv
PY   := $(VENV)/bin/python
DBT  := $(VENV)/bin/dbt

export AQPIPE_DB_PATH ?= $(CURDIR)/data/warehouse.duckdb
export DBT_PROFILES_DIR := $(CURDIR)/dbt
export PREFECT_SERVER_ANALYTICS_ENABLED := false

.PHONY: help setup pipeline ingest load dbt-run dbt-test dbt-docs snapshot api test schedule reset clean

help:
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed 's/:.*##/\t/'

setup:            ## create the venv and install dependencies
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install --upgrade pip
	$(VENV)/bin/pip install -r requirements.txt -e .

pipeline:         ## run the whole flow once: ingest, validate, load, dbt run + test
	$(PY) -m flows.daily_pipeline

ingest:           ## fetch upstream data and land it raw (no warehouse writes)
	$(PY) -m aqpipe.ingest

load:             ## load the whole manifest into the raw tables (idempotent replay)
	$(PY) -m aqpipe.load

dbt-run:          ## build the dbt models
	cd dbt && $(DBT) run

dbt-test:         ## run the dbt tests
	cd dbt && $(DBT) test

snapshot:         ## update the SCD2 snapshot of the city dimension
	cd dbt && $(DBT) snapshot

dbt-docs:         ## generate and serve the dbt docs site
	cd dbt && $(DBT) docs generate && $(DBT) docs serve

api:              ## serve the API on http://127.0.0.1:8000 (docs at /docs)
	$(VENV)/bin/uvicorn api.main:app --host 127.0.0.1 --port 8000

test:             ## run the pytest suite
	$(PY) -m pytest -q

schedule:         ## keep the flow running on its daily 04:30 UTC schedule
	$(PY) -m flows.daily_pipeline --serve

reset:            ## delete the warehouse and dbt artifacts, keep the raw files
	rm -rf data/warehouse.duckdb dbt/target dbt/logs .pytest_cache

clean:            ## delete the warehouse, raw files and dbt artifacts
	rm -rf data dbt/target dbt/logs .pytest_cache
