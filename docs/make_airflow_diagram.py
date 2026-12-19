"""Generate the Airflow DAG diagram (docs/images/airflow-dag.svg).

Run:  python docs/make_airflow_diagram.py
"""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
matplotlib.rcParams["svg.fonttype"] = "none"  # keep text as text: small, searchable SVG
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

OUT = Path(__file__).resolve().parent / "images"
GREY, BLUE, GREEN, AMBER, RED = "#475569", "#2563eb", "#059669", "#b7791f", "#c53030"
LIGHT, PINK = "#eef2ff", "#fff5f5"


def box(ax, x, y, w, h, title, lines, edge=GREY, face="white"):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08",
                                linewidth=1.6, edgecolor=edge, facecolor=face))
    ax.text(x + w / 2, y + h - 0.24, title, ha="center", va="top",
            fontsize=10.5, fontweight="bold", color="#0f172a")
    for i, ln in enumerate(lines):
        ax.text(x + w / 2, y + h - 0.56 - i * 0.27, ln, ha="center", va="top",
                fontsize=8.3, color=GREY)


def arrow(ax, x1, y1, x2, y2, color=GREY):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=13,
                                 linewidth=1.4, color=color))


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(12.5, 4.9))
    ax.set_xlim(0, 12.5)
    ax.set_ylim(0, 4.9)
    ax.axis("off")

    y, h = 2.35, 1.6
    box(ax, 0.2, y, 2.6, h, "ingest_raw", ["load_raw --batch-date {{ ds }}", "delete + insert that day",
                                           "retries: 2"], edge=GREY)
    box(ax, 3.3, y, 2.8, h, "dbt_staging_and_gates", ["staging + unit tests", "+ 4 quality gates",
                                                       "retries: 0 (data problem)"], edge=AMBER, face=LIGHT)
    box(ax, 6.6, y, 2.6, h, "dbt_publish", ["marts (contracts), snapshot,", "recon tests",
                                             "retries: 2"], edge=GREEN)
    box(ax, 9.7, y, 2.6, h, "build_report", ["charts for the README", "", "retries: 2"], edge=GREEN)
    for x1, x2, c in ((2.8, 3.3, GREY), (6.1, 6.6, AMBER), (9.2, 9.7, GREEN)):
        arrow(ax, x1, y + h / 2, x2, y + h / 2, c)

    ax.text(6.25, 4.55, "DAG finance_elt  ·  @daily  ·  max_active_runs = 1 (DuckDB: one writer)  ·  "
            "catchup off, history via `airflow backfill create`",
            ha="center", fontsize=9, color="#0f172a")

    box(ax, 3.3, 0.2, 5.9, 1.55, "any task fails",
        ["on_failure_callback: log + optional Slack-compatible webhook", "gate fails -> dbt_publish and build_report",
         "are upstream_failed: nothing is published"], edge=RED, face=PINK)
    arrow(ax, 4.7, y, 4.7, 1.75, RED)

    box(ax, 9.7, 0.2, 2.6, 1.55, "tested in CI", ["airflow dags test:", "3-day backfill, re-run,",
                                                   "corrupted day"], edge=BLUE, face=LIGHT)

    fig.tight_layout()
    fig.savefig(OUT / "airflow-dag.svg", format="svg")
    fig.savefig(OUT / "airflow-dag.png", dpi=150)
    plt.close(fig)
    print(f"Wrote {OUT / 'airflow-dag.svg'}")


if __name__ == "__main__":
    main()
