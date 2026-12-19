"""Write a Markdown data-quality summary of the last `dbt build`.

In CI this is appended to $GITHUB_STEP_SUMMARY, so every run (and every pull
request check) shows the gate results and the worst days at a glance, without
opening the logs. Locally it just prints.

    python -m pipeline.dq_summary
"""
from __future__ import annotations

import json
import os
from collections import Counter
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RUN_RESULTS = PROJECT_ROOT / "dbt" / "finance" / "target" / "run_results.json"
WAREHOUSE = Path(os.environ.get("WAREHOUSE_PATH", PROJECT_ROOT / "data" / "warehouse.duckdb"))

ICON = {"pass": "✅", "success": "✅", "warn": "⚠️", "fail": "❌", "error": "❌", "skipped": "⏭️"}


def _results() -> list[dict]:
    if not RUN_RESULTS.exists():
        return []
    return json.loads(RUN_RESULTS.read_text())["results"]


def build_summary() -> str:
    results = _results()
    lines = ["## Data-quality report", ""]
    if not results:
        return "\n".join(lines + ["No dbt run results found."])

    counts = Counter(r["status"] for r in results)
    lines.append(" · ".join(f"{ICON.get(s, '')} {s}: {n}" for s, n in sorted(counts.items())))
    lines += ["", "| Check | Kind | Status |", "| --- | --- | --- |"]

    def kind(uid: str) -> str:
        if uid.startswith("unit_test."):
            return "unit test"
        name = uid.split(".")[-1]
        if name.startswith("gate_"):
            return "quality gate"
        if name.startswith("assert_"):
            return "reconciliation / business rule"
        return ""

    for r in results:
        k = kind(r["unique_id"])
        if k:
            name = r["unique_id"].split(".")[-1]
            lines.append(f"| `{name}` | {k} | {ICON.get(r['status'], '')} {r['status']} |")

    if WAREHOUSE.exists():
        with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
            worst = con.execute(
                "select txn_date, total_count, valid_count, rejected_count, duplicate_count, "
                "error_rate_pct from main_marts.rpt_data_quality_daily "
                "order by error_rate_pct desc limit 5"
            ).fetchall()
        lines += ["", "**Worst five days by error rate**", "",
                  "| Date | Rows | Valid | Rejected | Duplicate | Error rate |",
                  "| --- | ---: | ---: | ---: | ---: | ---: |"]
        lines += [f"| {d} | {t:,} | {v:,} | {r:,} | {u:,} | {e:.2f}% |"
                  for d, t, v, r, u, e in worst]
    return "\n".join(lines) + "\n"


def main() -> None:
    summary = build_summary()
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if target:
        with open(target, "a", encoding="utf-8") as fh:
            fh.write(summary)
    print(summary)


if __name__ == "__main__":
    main()
