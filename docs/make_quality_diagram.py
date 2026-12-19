"""Generate the testing-layers diagram (docs/images/quality-gates.svg).

Run:  python docs/make_quality_diagram.py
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


def arrow(ax, x1, y1, x2, y2, color=GREY, label=None, dashed=False):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=13,
                                 linewidth=1.4, color=color,
                                 linestyle="--" if dashed else "-"))
    if label:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.12, label, ha="center", va="bottom",
                fontsize=8, color=color, fontweight="bold")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    fig, ax = plt.subplots(figsize=(12.5, 5.8))
    ax.set_xlim(0, 12.5)
    ax.set_ylim(0, 5.8)
    ax.axis("off")

    # Main data path, left to right.
    box(ax, 0.2, 2.6, 1.9, 1.35, "raw", ["as delivered,", "with defects"])
    box(ax, 2.6, 2.6, 2.2, 1.35, "staging", ["classify: valid /", "rejected / duplicate"], edge=BLUE)
    box(ax, 5.5, 2.35, 2.5, 1.85, "quality gates", ["error rate > 7%  warn", "error rate > 10%  fail",
                                                    "volume < 50% median  fail", "missing FX rate  fail"],
        edge=AMBER, face=LIGHT)
    box(ax, 8.7, 2.6, 1.85, 1.35, "marts", ["contract enforced", "+ schema tests"], edge=GREEN)
    box(ax, 11.0, 2.6, 1.35, 1.35, "reports", ["recon = 0", "then publish"], edge=GREEN)

    arrow(ax, 2.1, 3.27, 2.6, 3.27)
    arrow(ax, 4.8, 3.27, 5.5, 3.27, BLUE)
    arrow(ax, 8.0, 3.27, 8.7, 3.27, GREEN, "pass")
    arrow(ax, 10.55, 3.27, 11.0, 3.27, GREEN)

    # Failure path.
    box(ax, 5.5, 0.25, 2.5, 1.2, "build stops", ["downstream models skipped:", "bad day never published"],
        edge=RED, face=PINK)
    arrow(ax, 6.75, 2.35, 6.75, 1.45, RED, None)
    ax.text(6.88, 1.9, "fail", fontsize=8, color=RED, fontweight="bold", va="center")

    # Checks that run before / around the data.
    box(ax, 2.6, 4.45, 2.2, 1.15, "dbt unit tests", ["SQL logic on", "hand-written rows"], edge=BLUE, face=LIGHT)
    arrow(ax, 3.7, 4.45, 3.7, 3.95, BLUE, dashed=True)
    box(ax, 8.7, 4.45, 3.65, 1.15, "negative tests (pytest)",
        ["inject an incident into a copy of raw,", "assert the matching gate fires"], edge=RED, face=PINK)
    arrow(ax, 8.7, 5.0, 8.0, 4.2, RED, dashed=True)

    box(ax, 0.2, 0.25, 4.6, 1.2, "CI on every push and pull request",
        ["pytest -> pipeline + dbt build -> negative tests", "-> data-quality summary on the PR check"],
        edge=GREY, face=LIGHT)

    fig.tight_layout()
    fig.savefig(OUT / "quality-gates.svg", format="svg")
    fig.savefig(OUT / "quality-gates.png", dpi=150)
    plt.close(fig)
    print(f"Wrote {OUT / 'quality-gates.svg'}")


if __name__ == "__main__":
    main()
