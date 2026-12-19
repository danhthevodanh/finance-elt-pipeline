"""Airflow DAG: the same pipeline as `make demo`, run one day at a time.

    ingest_raw  ->  dbt_staging_and_gates  ->  dbt_publish  ->  build_report

Each task shells out to the project's own entry points, so there is one
implementation of the logic, not two (see "Why BashOperator, not Cosmos" in the
README). dbt is split in two on purpose: the quality gates get their own task,
so a bad delivery shows up in the Airflow UI as "gates failed" and the marts
task never starts.

Design choices worth knowing:

* `{{ ds }}` is the batch date. Ingestion loads exactly that day (delete +
  insert), so re-running a day replaces it and a backfill adds each day once.
* `max_active_runs=1`: DuckDB allows one writer at a time, so runs (including
  backfill runs) go strictly one after another instead of fighting for the lock.
* Retries are for transient failures only. The gate task has `retries=0`: a
  failed quality gate is a data problem, and retrying it would only delay the
  alert by the retry delays without any chance of passing.
* Every task failure calls `alert_on_failure`, which logs a one-line summary
  and, if ALERT_WEBHOOK_URL is set, posts it to that (Slack-compatible) webhook.
"""
from __future__ import annotations

import json
import logging
import os
import urllib.request
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

# Project is mounted here inside the Airflow container (see docker-compose.yml).
PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/airflow/project")

COMMON_ENV = {
    "WAREHOUSE_PATH": os.getenv("WAREHOUSE_PATH", f"{PROJECT_DIR}/data/warehouse.duckdb"),
    "DBT_PROFILES_DIR": f"{PROJECT_DIR}/dbt/finance",
    "DO_NOT_TRACK": "1",
}

log = logging.getLogger(__name__)


def alert_on_failure(context) -> None:
    """Failure callback: log a summary, and post it to a webhook if configured."""
    ti = context["ti"]
    message = (
        f":red_circle: finance_elt failed - task `{ti.task_id}`, "
        f"batch {context.get('ds')}, try {ti.try_number}. "
        f"Error: {context.get('exception')}"
    )
    log.error(message)
    url = os.getenv("ALERT_WEBHOOK_URL")
    if not url:
        return
    req = urllib.request.Request(
        url, data=json.dumps({"text": message}).encode(),
        headers={"Content-Type": "application/json"}, method="POST",
    )
    try:
        urllib.request.urlopen(req, timeout=10)
    except Exception:  # an alerting outage must not mask the original failure
        log.exception("could not deliver failure alert to ALERT_WEBHOOK_URL")


default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": alert_on_failure,
}


def _bash(task_id: str, command: str, **kwargs) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"set -euo pipefail; cd {PROJECT_DIR} && {command}",
        env=COMMON_ENV,
        append_env=True,
        **kwargs,
    )


with DAG(
    dag_id="finance_elt",
    description="Daily multi-currency transaction ELT (ingest -> gates -> marts -> report).",
    start_date=datetime(2026, 10, 1),
    schedule="@daily",
    catchup=False,          # history is loaded with an explicit backfill instead
    max_active_runs=1,      # DuckDB: one writer at a time
    default_args=default_args,
    tags=["finance", "elt", "dbt", "duckdb"],
    doc_md=__doc__,
) as dag:

    ingest = _bash(
        "ingest_raw",
        "python -m ingestion.load_raw --batch-date {{ ds }} --offline",
    )

    gates = _bash(
        "dbt_staging_and_gates",
        "cd dbt/finance && dbt build --selector staging_and_gates",
        retries=0,
        doc_md="Staging + unit tests + quality gates. Fails fast on bad data; never retried.",
    )

    publish = _bash(
        "dbt_publish",
        "cd dbt/finance && dbt build --selector publish",
    )

    report = _bash(
        "build_report",
        "python -m dashboard.build_report",
    )

    ingest >> gates >> publish >> report
