"""Build the static report: three charts that answer the business questions, plus
a metrics summary. Reads the marts/quality views from DuckDB and writes PNGs into
docs/images/, so the README always shows numbers from a real run.

This is the verifiable "dashboard" artifact. An optional interactive Streamlit
version lives in dashboard/app.py.
"""
from __future__ import annotations

import os
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")  # headless: no display needed
import matplotlib.pyplot as plt  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
# Same convention as the loader and dbt: WAREHOUSE_PATH wins, else the default file.
WAREHOUSE_PATH = Path(os.environ.get("WAREHOUSE_PATH", PROJECT_ROOT / "data" / "warehouse.duckdb"))
# REPORT_DIR lets a test run (or a scheduler) write somewhere other than the
# committed docs/ folder, so a run on test data never overwrites the README charts.
REPORT_DIR = Path(os.environ.get("REPORT_DIR", PROJECT_ROOT / "docs"))
IMAGES_DIR = REPORT_DIR / "images"


def _con() -> duckdb.DuckDBPyConnection:
    return duckdb.connect(str(WAREHOUSE_PATH), read_only=True)


def chart_daily_volume(con: duckdb.DuckDBPyConnection) -> None:
    df = con.execute(
        """
        select txn_date, sum(total_eur) as total_eur
        from main_marts.rpt_daily_volume
        group by txn_date order by txn_date
        """
    ).df()
    fig, ax = plt.subplots(figsize=(9, 4))
    ax.plot(df["txn_date"], df["total_eur"], color="#2563eb")
    ax.set_title("Q1 — Daily transaction value (EUR)")
    ax.set_ylabel("EUR")
    ax.grid(True, alpha=0.3)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(IMAGES_DIR / "q1_daily_volume_eur.svg")
    plt.close(fig)


def chart_fx(con: duckdb.DuckDBPyConnection) -> None:
    df = con.execute(
        """
        select rate_date, currency, pct_change_from_start
        from main_marts.rpt_fx_daily order by rate_date
        """
    ).df()
    fig, ax = plt.subplots(figsize=(9, 4))
    for cur, grp in df.groupby("currency"):
        ax.plot(grp["rate_date"], grp["pct_change_from_start"], label=cur)
    ax.set_title("Q2 — FX movement vs. start of window (% per currency)")
    ax.set_ylabel("% change from day 1")
    ax.axhline(0, color="#999", linewidth=0.8)
    ax.legend(ncol=5, fontsize=8)
    ax.grid(True, alpha=0.3)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(IMAGES_DIR / "q2_fx_movement.svg")
    plt.close(fig)


def chart_data_quality(con: duckdb.DuckDBPyConnection) -> None:
    df = con.execute(
        """
        select txn_date, valid_count, rejected_count, duplicate_count, error_rate_pct
        from main_marts.rpt_data_quality_daily order by txn_date
        """
    ).df()
    fig, ax = plt.subplots(figsize=(9, 4))
    ax.bar(df["txn_date"], df["rejected_count"], label="rejected", color="#dc2626")
    ax.bar(df["txn_date"], df["duplicate_count"], bottom=df["rejected_count"],
           label="duplicate", color="#f59e0b")
    ax.set_title("Q3 — Data-quality issues caught per day")
    ax.set_ylabel("rows")
    ax.legend()
    ax.grid(True, alpha=0.3)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(IMAGES_DIR / "q3_data_quality.svg")
    plt.close(fig)


def write_metrics(con: duckdb.DuckDBPyConnection) -> None:
    recon = con.execute("select * from main_quality.recon_transactions").fetchone()
    marts = con.execute(
        "select count_diff, amount_diff from main_quality.recon_marts"
    ).fetchone()
    fct_rows, total_eur = con.execute(
        "select count(*), round(sum(amount_eur), 2) from main_marts.fct_transactions"
    ).fetchone()
    lines = [
        "# Pipeline metrics (latest run)",
        "",
        f"- Raw transactions ingested: **{recon[0]:,}**",
        f"- Valid (loaded to marts): **{recon[1]:,}**",
        f"- Rejected (data-quality): **{recon[2]:,}**",
        f"- Duplicates removed: **{recon[3]:,}**",
        f"- Raw vs staging reconciliation difference: **{recon[4]}** (must be 0)",
        f"- Marts count diff / amount diff: **{marts[0]} / {marts[1]}** (both must be 0)",
        f"- Fact rows: **{fct_rows:,}**",
        f"- Total converted volume: **€{total_eur:,.2f}**",
    ]
    (REPORT_DIR / "metrics.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


def main() -> None:
    IMAGES_DIR.mkdir(parents=True, exist_ok=True)
    con = _con()
    chart_daily_volume(con)
    chart_fx(con)
    chart_data_quality(con)
    write_metrics(con)
    con.close()
    print(f"\n[build_report] charts written to {IMAGES_DIR}")


if __name__ == "__main__":
    main()
