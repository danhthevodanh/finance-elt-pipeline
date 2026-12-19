"""Generate the workflow diagram (docs/images/workflow.svg + .png).

Kept in the repo so the diagram is reproducible from code, not a one-off export.
Run:  python docs/make_diagram.py
"""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

OUT = Path(__file__).resolve().parent / "images"

BLUE = "#2563eb"
GREEN = "#059669"
RED = "#dc2626"
GREY = "#475569"
LIGHT = "#eef2ff"


def box(ax, x, y, w, h, title, lines, edge=GREY, face="white"):
    ax.add_patch(
        FancyBboxPatch(
            (x, y), w, h,
            boxstyle="round,pad=0.02,rounding_size=0.08",
            linewidth=1.6, edgecolor=edge, facecolor=face,
        )
    )
    ax.text(x + w / 2, y + h - 0.26, title, ha="center", va="top",
            fontsize=11, fontweight="bold", color="#0f172a")
    for i, ln in enumerate(lines):
        ax.text(x + w / 2, y + h - 0.60 - i * 0.30, ln, ha="center", va="top",
                fontsize=8.5, color=GREY)


def arrow(ax, x1, y1, x2, y2, color=GREY):
    ax.add_patch(
        FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>",
                        mutation_scale=14, linewidth=1.4, color=color)
    )


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(10.5, 7.2))
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 12)
    ax.axis("off")

    ax.text(0.2, 11.6, "Finance ELT — daily workflow", fontsize=15,
            fontweight="bold", color="#0f172a")
    ax.text(0.2, 11.15, "Each layer is tested; every row is reconciled end to end.",
            fontsize=9.5, color=GREY)

    # Sources
    box(ax, 0.4, 9.2, 4.0, 1.4, "FX rates (API)",
        ["incremental, daily", "offline synthetic fallback"], edge=BLUE)
    box(ax, 4.9, 9.2, 4.0, 1.4, "Transactions (batch)",
        ["synthetic, multi-currency", "defects injected on purpose"], edge=BLUE)

    # raw
    box(ax, 0.4, 7.4, 8.5, 1.2, "raw  (append-only landing)",
        ["stored exactly as received + ingested_at, source_name",
         "idempotent: delete + reload per batch date"], edge=GREY, face=LIGHT)

    # staging
    box(ax, 0.4, 5.6, 8.5, 1.2, "staging  (views)",
        ["cast types · dedupe · classify each row:",
         "valid / rejected / duplicate"], edge=GREY, face=LIGHT)

    # marts + quality
    box(ax, 0.4, 3.4, 4.1, 1.7, "marts  (star schema)",
        ["fct_transactions + dims", "FX conversion to EUR",
         "SCD2 account snapshot"], edge=GREEN, face="white")
    box(ax, 4.8, 3.4, 4.1, 1.7, "quality",
        ["rejected rows (with reason)", "reconciliation:",
         "raw = valid+rejected+dup"], edge=RED, face="white")

    # report
    box(ax, 0.4, 1.4, 8.5, 1.2, "report / dashboard",
        ["Q1 daily volume · Q2 FX movement · Q3 data-quality"], edge=BLUE, face=LIGHT)

    # vertical arrows
    arrow(ax, 2.4, 9.2, 2.4, 8.6)
    arrow(ax, 6.9, 9.2, 6.9, 8.6)
    arrow(ax, 4.65, 7.4, 4.65, 6.8)
    arrow(ax, 4.65, 5.6, 2.45, 5.1)
    arrow(ax, 4.65, 5.6, 6.85, 5.1)
    arrow(ax, 2.45, 3.4, 4.0, 2.6)

    # side rail: orchestration + dbt
    box(ax, 9.3, 7.4, 2.4, 3.2, "orchestration",
        ["Airflow DAG", "or make demo", "", "retries", "backfill",
         "{{ ds }} batch date"], edge="#7c3aed", face="white")
    box(ax, 9.3, 3.4, 2.4, 2.6, "dbt build",
        ["models", "snapshot", "schema tests", "reconciliation", "tests"],
        edge="#0891b2", face="white")
    arrow(ax, 9.3, 8.0, 8.9, 8.0, color="#7c3aed")
    arrow(ax, 9.3, 4.6, 8.9, 4.6, color="#0891b2")

    fig.tight_layout()
    fig.savefig(OUT / "workflow.svg", bbox_inches="tight")
    fig.savefig(OUT / "workflow.png", dpi=130, bbox_inches="tight")
    plt.close(fig)
    print(f"[make_diagram] wrote {OUT / 'workflow.svg'} and workflow.png")


if __name__ == "__main__":
    main()
