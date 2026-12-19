"""Optional Airflow DAG that runs the same three steps as `make demo`.

This exists to show the pipeline orchestrated by a real scheduler. It is NOT
required to run the project — `make demo` runs the identical logic with no
infrastructure. The DAG is deliberately thin: each task shells out to the same
entry points, so there is one implementation of the logic, not two.

The schedule is daily; {{ ds }} is Airflow's execution date, passed as the batch
date, so a backfill (`airflow dags backfill`) re-runs past days safely thanks to
the idempotent load.
"""
from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

# Project is mounted here inside the Airflow container (see docker-compose.yml).
PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/airflow/project")

common_env = {
    "WAREHOUSE_PATH": f"{PROJECT_DIR}/data/warehouse.duckdb",
    "DBT_PROFILES_DIR": f"{PROJECT_DIR}/dbt/finance",
    "DO_NOT_TRACK": "1",
}

default_args = {
    "owner": "data-eng",
    "retries": 2,
}

with DAG(
    dag_id="finance_elt",
    description="Daily multi-currency transaction ELT (ingest -> dbt -> report).",
    start_date=datetime(2026, 10, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["finance", "elt", "dbt", "duckdb"],
) as dag:

    ingest = BashOperator(
        task_id="ingest_raw",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python -m ingestion.load_raw --batch-date {{ ds }} --offline"
        ),
        env=common_env,
        append_env=True,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT_DIR}/dbt/finance && dbt build",
        env=common_env,
        append_env=True,
    )

    report = BashOperator(
        task_id="build_report",
        bash_command=f"cd {PROJECT_DIR} && python -m dashboard.build_report",
        env=common_env,
        append_env=True,
    )

    ingest >> dbt_build >> report
