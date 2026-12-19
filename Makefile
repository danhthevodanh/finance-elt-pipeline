.PHONY: help install demo ingest build report test test-sql test-gates test-negative test-airflow dq clean dbt-docs

# Absolute path to the DuckDB warehouse, shared by every step.
export WAREHOUSE_PATH := $(CURDIR)/data/warehouse.duckdb
export DBT_PROFILES_DIR := $(CURDIR)/dbt/finance
export DO_NOT_TRACK := 1

START_DATE ?= 2026-10-01
BATCH_DATE ?= 2026-11-30

help:
	@echo "Targets:"
	@echo "  make install   Install Python dependencies"
	@echo "  make demo      Run the whole pipeline end to end (offline)"
	@echo "  make ingest    Load raw feeds only"
	@echo "  make build     Run dbt (models, snapshot, tests)"
	@echo "  make report    Rebuild the report charts"
	@echo "  make test      Run pytest + dbt tests"
	@echo "  make test-sql  dbt unit tests only (SQL logic on hand-written rows)"
	@echo "  make test-gates  Data-quality gates only"
	@echo "  make test-negative  Inject incidents, check each gate catches its own"
	@echo "  make test-airflow  DAG tests (needs Apache Airflow installed)"
	@echo "  make dq        Print the data-quality summary of the last dbt run"
	@echo "  make clean     Delete the warehouse and generated artifacts"

install:
	pip install -r requirements.txt

# One command, no infrastructure: synthetic FX, DuckDB warehouse, charts.
demo:
	python -m pipeline.run --start-date $(START_DATE) --batch-date $(BATCH_DATE) --offline

ingest:
	python -m ingestion.load_raw --start-date $(START_DATE) --batch-date $(BATCH_DATE) --offline

build:
	cd dbt/finance && dbt build

report:
	python -m dashboard.build_report

test:
	pytest -q
	cd dbt/finance && dbt test

test-sql:
	cd dbt/finance && dbt test --select "test_type:unit"

test-gates:
	cd dbt/finance && dbt test --select "tag:quality_gate"

test-negative:
	pytest -q -m integration -o addopts=""

test-airflow:
	pytest -q -m airflow -o addopts=""

dq:
	python -m pipeline.dq_summary

dbt-docs:
	cd dbt/finance && dbt docs generate && dbt docs serve

clean:
	rm -f data/warehouse.duckdb
	rm -rf dbt/finance/target dbt/finance/dbt_packages
	rm -f docs/images/*.png docs/metrics.md
