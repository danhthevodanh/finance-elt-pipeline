"""End-to-end runner: ingest -> dbt build -> reporting.

This is the plain-Python orchestration used by `make demo`. It runs the same
three steps the Airflow DAG runs, so you can execute the whole pipeline with zero
infrastructure, then swap in Airflow later without changing any task logic.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = PROJECT_ROOT / "dbt" / "finance"
WAREHOUSE_PATH = Path(os.environ.get("WAREHOUSE_PATH", PROJECT_ROOT / "data" / "warehouse.duckdb"))


def _env() -> dict[str, str]:
    env = os.environ.copy()
    env["WAREHOUSE_PATH"] = str(WAREHOUSE_PATH)
    env["DBT_PROFILES_DIR"] = str(DBT_DIR)
    env.setdefault("DO_NOT_TRACK", "1")  # dbt anonymous stats off
    return env


def step_ingest(batch_date: str, offline: bool, start_date: str | None = None) -> None:
    span = f"{start_date}..{batch_date}" if start_date else batch_date
    print(f"\n=== 1/3 Ingest raw (batch {span}) ===")
    cmd = [sys.executable, "-m", "ingestion.load_raw", "--batch-date", batch_date]
    if start_date:
        cmd += ["--start-date", start_date]
    if offline:
        cmd.append("--offline")
    subprocess.run(cmd, cwd=PROJECT_ROOT, env=_env(), check=True)


def step_transform() -> None:
    print("\n=== 2/3 Transform + test (dbt build) ===")
    subprocess.run(["dbt", "build"], cwd=DBT_DIR, env=_env(), check=True)


def step_report() -> None:
    print("\n=== 3/3 Build reporting charts ===")
    subprocess.run(
        [sys.executable, "-m", "dashboard.build_report"],
        cwd=PROJECT_ROOT,
        env=_env(),
        check=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the finance ELT pipeline end to end.")
    parser.add_argument("--batch-date", default=dt.date.today().isoformat())
    parser.add_argument("--start-date",
                        help="Load every day from this date up to --batch-date.")
    parser.add_argument("--offline", action="store_true",
                        help="Use synthetic FX rates instead of the live source.")
    parser.add_argument("--skip-report", action="store_true")
    args = parser.parse_args()

    step_ingest(args.batch_date, args.offline, args.start_date)
    step_transform()
    if not args.skip_report:
        step_report()
    print("\nPipeline finished. Warehouse:", WAREHOUSE_PATH)


if __name__ == "__main__":
    main()
