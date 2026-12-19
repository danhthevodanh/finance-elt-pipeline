"""Tests for the Airflow DAG (dags/finance_elt_dag.py).

Two levels:

* **DAG integrity** - the file imports cleanly under Airflow 3, and the
  operational policies the design relies on are actually set (one active run
  at a time, no retries on the quality-gate task, an alert on every failure).
* **End to end through Airflow** - `airflow dags test` runs real task
  instances against a fresh warehouse: a three-day backfill, a re-run of one
  day (idempotency), and a corrupted day that must stop the run at the gates.

These need Apache Airflow installed (it is heavy and pinned with Airflow's
constraints file), so they carry the `airflow` marker and run in their own CI
job:   pytest -m airflow -o addopts=""
"""
from __future__ import annotations

import datetime as dt
import json
import os
import re
import subprocess
from collections import Counter
from pathlib import Path

import duckdb
import pytest

pytest.importorskip("airflow")
from airflow.dag_processing.dagbag import DagBag  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = PROJECT_ROOT / "dags"
pytestmark = pytest.mark.airflow

TASKS = ["ingest_raw", "dbt_staging_and_gates", "dbt_publish", "build_report"]


# --------------------------------------------------------------------------- #
# DAG integrity (no database, no task execution)

@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert bag.import_errors == {}, bag.import_errors
    return bag.dags["finance_elt"]


def test_tasks_run_in_a_single_chain(dag):
    assert [t.task_id for t in dag.topological_sort()] == TASKS
    for upstream, downstream in zip(TASKS, TASKS[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}


def test_only_one_run_at_a_time_because_duckdb_has_one_writer(dag):
    assert dag.max_active_runs == 1


def test_history_is_loaded_by_explicit_backfill_not_catchup(dag):
    assert dag.catchup is False


def test_quality_gate_failures_are_not_retried(dag):
    assert dag.get_task("dbt_staging_and_gates").retries == 0
    for task_id in ("ingest_raw", "dbt_publish", "build_report"):
        assert dag.get_task(task_id).retries >= 1, f"{task_id} should retry transient errors"


def test_every_task_alerts_on_failure_and_has_a_timeout(dag):
    for task in dag.tasks:
        assert task.on_failure_callback, task.task_id
        assert task.execution_timeout is not None, task.task_id


def test_batch_date_is_the_logical_date(dag):
    assert "--batch-date {{ ds }}" in dag.get_task("ingest_raw").bash_command


# --------------------------------------------------------------------------- #
# End to end through Airflow

@pytest.fixture(scope="module")
def airflow_env(tmp_path_factory) -> dict[str, str]:
    """An isolated Airflow home + empty warehouse, with the DAG serialized."""
    home = tmp_path_factory.mktemp("airflow_home")
    env = os.environ.copy()
    env.update(
        AIRFLOW_HOME=str(home),
        AIRFLOW__CORE__DAGS_FOLDER=str(DAGS_DIR),
        AIRFLOW__CORE__LOAD_EXAMPLES="false",
        PROJECT_DIR=str(PROJECT_ROOT),
        WAREHOUSE_PATH=str(home / "warehouse.duckdb"),
        REPORT_DIR=str(home / "report"),  # never overwrite the committed charts
        DO_NOT_TRACK="1",
    )
    for cmd in (["airflow", "db", "migrate"], ["airflow", "dags", "reserialize"]):
        run(cmd, env, check=True)
    return env


def run(cmd: list[str], env: dict[str, str], timeout: int = 180,
        check: bool = False) -> subprocess.CompletedProcess:
    """subprocess.run with a hard timeout; on timeout, fail with the log so far
    instead of hanging the CI job."""
    try:
        return subprocess.run(cmd, env=env, capture_output=True, text=True,
                              timeout=timeout, check=check, stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired as exc:
        out = (exc.stdout or b"")
        out = out.decode(errors="replace") if isinstance(out, bytes) else out
        pytest.fail(f"{' '.join(cmd)} timed out after {timeout}s; last output:\n{out[-4000:]}")


def dags_test(env: dict[str, str], day: str) -> tuple[int, dict[str, str], str]:
    """Run the DAG for `day`; return (exit code, {task_id: state}, log)."""
    proc = run(["airflow", "dags", "test", "finance_elt", day], env)
    log = proc.stdout + proc.stderr
    run_id = re.search(r"run_id=(manual__[^,\s]+)", log).group(1)
    out = run(["airflow", "tasks", "states-for-dag-run", "finance_elt", run_id,
               "--output", "json"], env, check=True).stdout
    states = {row["task_id"]: row["state"] for row in json.loads(out[out.index("["):])}
    return proc.returncode, states, log


def expected_rows_per_day() -> Counter:
    from ingestion.transactions import generate_accounts, generate_transactions
    return Counter(t.txn_date.isoformat() for t in generate_transactions(generate_accounts()))


def rows_per_day(env) -> dict[str, int]:
    with duckdb.connect(env["WAREHOUSE_PATH"], read_only=True) as con:
        return {str(d): n for d, n in con.execute(
            "select batch_date, count(*) from raw.raw_transactions group by 1").fetchall()}


def fact_count(env) -> int:
    with duckdb.connect(env["WAREHOUSE_PATH"], read_only=True) as con:
        return con.execute("select count(*) from main_marts.fct_transactions").fetchone()[0]


BACKFILL = ["2026-11-27", "2026-11-28", "2026-11-29"]


def test_backfill_loads_each_day_exactly_once(airflow_env):
    for day in BACKFILL:
        code, states, _ = dags_test(airflow_env, day)
        assert code == 0 and set(states.values()) == {"success"}, (day, states)
    assert (Path(airflow_env["REPORT_DIR"]) / "metrics.md").exists(), "report not written"

    expected = expected_rows_per_day()
    assert rows_per_day(airflow_env) == {d: expected[d] for d in BACKFILL}


def test_rerunning_a_day_replaces_it_instead_of_adding_to_it(airflow_env):
    before_rows, before_fact = rows_per_day(airflow_env), fact_count(airflow_env)
    code, states, _ = dags_test(airflow_env, BACKFILL[1])
    assert code == 0, states
    assert rows_per_day(airflow_env) == before_rows
    assert fact_count(airflow_env) == before_fact


def test_bad_data_stops_the_run_at_the_gates_and_alerts(airflow_env):
    """An earlier day gets corrupted (20% of rows lose their currency). The next
    run must fail at the gate task - without retrying it - never publish, and
    raise the failure alert."""
    with duckdb.connect(airflow_env["WAREHOUSE_PATH"]) as con:
        con.execute(f"""
            update raw.raw_transactions set currency = null
            where batch_date = '{BACKFILL[0]}' and hash(transaction_id) % 5 = 0
        """)
    next_day = (dt.date.fromisoformat(BACKFILL[-1]) + dt.timedelta(days=1)).isoformat()
    code, states, log = dags_test(airflow_env, next_day)

    assert code != 0
    assert states == {
        "ingest_raw": "success",
        "dbt_staging_and_gates": "failed",
        "dbt_publish": "upstream_failed",
        "build_report": "upstream_failed",
    }
    assert "finance_elt failed - task `dbt_staging_and_gates`" in log
    assert "try 1." in log, "the gate task must not be retried"
