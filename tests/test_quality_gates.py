"""Negative tests for the data-quality gates ("testing the tests").

A quality gate that never fires is indistinguishable from one that's broken.
Each test here copies a known-good warehouse, injects one realistic incident
into the raw layer, runs `dbt build`, and asserts that *the specific gate meant
for that incident* fails (or warns) — and that a clean run stays green.

These need a built warehouse (`make demo` first) and run dbt, so they're marked
`integration` and kept out of the fast unit run:

    pytest -m integration
"""
from __future__ import annotations

import json
import math
import os
import shutil
import subprocess
from pathlib import Path

import duckdb
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = PROJECT_ROOT / "dbt" / "finance"
SOURCE_WAREHOUSE = PROJECT_ROOT / "data" / "warehouse.duckdb"

pytestmark = pytest.mark.integration


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    if not SOURCE_WAREHOUSE.exists():
        pytest.skip("no warehouse yet - run `make demo` first")
    dst = tmp_path / "warehouse.duckdb"
    shutil.copy(SOURCE_WAREHOUSE, dst)
    return dst


def _busiest_day(con: duckdb.DuckDBPyConnection) -> str:
    return str(con.execute(
        "select txn_date from raw.raw_transactions group by 1 order by count(*) desc limit 1"
    ).fetchone()[0])


def run_dbt_build(warehouse: Path, tmp_path: Path) -> dict[str, str]:
    """Run `dbt build` against `warehouse`; return {node name: status}."""
    target = tmp_path / "target"
    env = os.environ.copy()
    env.update(
        WAREHOUSE_PATH=str(warehouse),
        DBT_PROFILES_DIR=str(DBT_DIR),
        DO_NOT_TRACK="1",
    )
    subprocess.run(
        ["dbt", "build", "--target-path", str(target), "--no-partial-parse"],
        cwd=DBT_DIR, env=env, capture_output=True, text=True,
    )
    results = json.loads((target / "run_results.json").read_text())["results"]
    return {r["unique_id"].split(".")[-1]: r["status"] for r in results}


def failed(statuses: dict[str, str]) -> set[str]:
    return {name for name, s in statuses.items() if s in ("fail", "error")}


# --------------------------------------------------------------------------- #

def test_clean_warehouse_passes_every_gate(warehouse, tmp_path):
    statuses = run_dbt_build(warehouse, tmp_path)
    assert failed(statuses) == set()
    assert statuses["gate_error_rate_max"] == "pass"


def test_broken_source_day_trips_the_error_rate_gate(warehouse, tmp_path):
    """Incident: an upstream bug drops the currency on 20% of one day's rows."""
    with duckdb.connect(str(warehouse)) as con:
        day = _busiest_day(con)
        con.execute(f"""
            update raw.raw_transactions set currency = null
            where txn_date = '{day}' and hash(transaction_id) % 5 = 0
        """)
    statuses = run_dbt_build(warehouse, tmp_path)
    assert "gate_error_rate_max" in failed(statuses)
    assert statuses["fct_transactions"] == "skipped", "bad day must not be published"


def _error_rate(con: duckdb.DuckDBPyConnection, day: str) -> tuple[float, int]:
    """Error rate and row count for `day`, read through the real report view
    (staging and the report are views, so they reflect raw edits immediately)."""
    return con.execute(
        "select error_rate_pct, total_count from main_marts.rpt_data_quality_daily "
        f"where txn_date = '{day}'"
    ).fetchone()


def test_moderate_drift_only_warns(warehouse, tmp_path):
    """Incident: extra bad rows push one day to ~8.5% - visible, not blocking."""
    with duckdb.connect(str(warehouse)) as con:
        day = _busiest_day(con)
        base_rate, total = _error_rate(con, day)
        extra = math.ceil((8.5 - float(base_rate)) / 100 * total)
        con.execute(f"""
            update raw.raw_transactions set amount = -1
            where transaction_id in (
                select transaction_id from raw.raw_transactions
                where txn_date = '{day}' and currency is not null and amount > 0
                order by transaction_id limit {extra}
            )
        """)
        rate = float(_error_rate(con, day)[0])
    assert 7 < rate < 10, f"scenario setup drifted: error rate {rate:.2f}%"
    statuses = run_dbt_build(warehouse, tmp_path)
    assert statuses["gate_error_rate_warn"] == "warn"
    assert failed(statuses) == set(), "a warning-level drift must not block the build"


def test_missing_fx_rate_blocks_publication(warehouse, tmp_path):
    """Incident: the FX feed skips one currency for one day. Without a gate the
    inner join would quietly drop those transactions from the fact table. With
    it, the gate names the missing (date, currency) and dbt skips rebuilding
    the fact table and everything downstream, so the incomplete data is never
    published."""
    with duckdb.connect(str(warehouse)) as con:
        day = _busiest_day(con)
        con.execute(f"delete from raw.raw_fx_rates where rate_date = '{day}' and currency = 'USD'")
    statuses = run_dbt_build(warehouse, tmp_path)
    assert "gate_every_transaction_has_an_fx_rate" in failed(statuses)
    assert statuses["fct_transactions"] == "skipped"
    assert statuses["rpt_daily_volume"] == "skipped"


def test_partial_delivery_trips_the_volume_gate(warehouse, tmp_path):
    """Incident: only ~20% of a day's file arrives."""
    with duckdb.connect(str(warehouse)) as con:
        day = _busiest_day(con)
        con.execute(f"""
            delete from raw.raw_transactions
            where txn_date = '{day}' and hash(transaction_id) % 5 <> 0
        """)
    statuses = run_dbt_build(warehouse, tmp_path)
    assert "gate_daily_volume_not_collapsed" in failed(statuses)
    assert statuses["fct_transactions"] == "skipped", "partial day must not be published"


def test_redelivered_rows_are_deduplicated_not_double_counted(warehouse, tmp_path):
    """A source re-sends a handful of rows: the build stays green and the fact
    table's row count is unchanged."""
    with duckdb.connect(str(warehouse)) as con:
        before = con.execute("select count(*) from main_marts.fct_transactions").fetchone()[0]
        con.execute("""
            insert into raw.raw_transactions
            select * replace (ingested_at + interval 1 hour as ingested_at)
            from raw.raw_transactions
            where currency is not null and amount > 0
            limit 20
        """)
    statuses = run_dbt_build(warehouse, tmp_path)
    assert failed(statuses) == set()
    with duckdb.connect(str(warehouse), read_only=True) as con:
        after = con.execute("select count(*) from main_marts.fct_transactions").fetchone()[0]
    assert after == before


def test_dag_selectors_cover_every_dbt_node_exactly_once():
    """The DAG runs `--selector staging_and_gates` then `--selector publish`;
    together they must equal a plain `dbt build` - no node twice, none missed."""
    env = os.environ.copy()
    env.update(DBT_PROFILES_DIR=str(DBT_DIR), DO_NOT_TRACK="1",
               WAREHOUSE_PATH=str(SOURCE_WAREHOUSE))

    def ls(*args: str) -> set[str]:
        out = subprocess.run(
            ["dbt", "-q", "ls", "--resource-type", "model", "test", "unit_test",
             "snapshot", "seed", *args],
            cwd=DBT_DIR, env=env, capture_output=True, text=True, check=True,
        ).stdout
        return set(out.split())

    gates, publish, everything = ls("--selector", "staging_and_gates"), ls("--selector", "publish"), ls()
    assert gates and publish
    assert gates & publish == set()
    assert gates | publish == everything
