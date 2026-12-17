"""Figures of the Web lab 2 report, drawn from the CSV files in results/web-lab2/.

    uv run --no-project --python 3.14 --with matplotlib python experiments/web_lab2/plots.py
"""

import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parents[2] / "results" / "web-lab2"
OUT = RESULTS / "figures"
BLUE, ORANGE = "#257de0", "#f47230"
INK, MUTED, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
MODES = {"protected": "FOR UPDATE", "conditional": "умовний UPDATE", "unprotected": "без захисту"}

plt.rcParams.update(
    {
        "figure.dpi": 180,
        "figure.facecolor": "white",
        "font.size": 9,
        "text.color": INK,
        "axes.labelcolor": MUTED,
        "axes.edgecolor": AXIS,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "axes.grid.axis": "y",
        "axes.axisbelow": True,
        "grid.color": GRID,
        "grid.linewidth": 0.6,
        "legend.frameon": False,
    }
)


def read(name: str) -> list[dict[str, str]]:
    with (RESULTS / name).open(encoding="utf-8") as file:
        return list(csv.DictReader(file))


def save(fig: plt.Figure, name: str) -> None:
    OUT.mkdir(exist_ok=True)
    fig.savefig(OUT / name, bbox_inches="tight", metadata={"Software": None})
    plt.close(fig)
    print(OUT / name)


def compare() -> None:
    rows = read("compare/runs.csv")
    fig, axes = plt.subplots(1, 3, figsize=(7.6, 2.9), sharey=True)
    panels = (
        ("scarce", "50 місць,\n600 запитів"),
        ("plenty", "600 місць,\n600 запитів"),
        ("sustained", "50 місць,\n6000 запитів"),
    )
    for ax, (shape, title) in zip(axes, panels, strict=True):
        for x, (mode, color) in enumerate((("protected", BLUE), ("conditional", ORANGE))):
            values = [float(r["requests_per_s"]) for r in rows if (r["mode"], r["shape"]) == (mode, shape)]
            median = statistics.median(values)
            ax.bar(x, median, 0.62, color=color)
            ax.scatter([x] * len(values), values, s=14, color=INK, zorder=3)
            ax.text(x, median * 0.45, f"{median:.0f}", ha="center", color="white", fontsize=9)
        ax.set_xticks([0, 1], ["FOR\nUPDATE", "умовний\nUPDATE"])
        ax.set_title(title, fontsize=9)
    axes[0].set_ylabel("запитів/с (стовпчик — медіана,\nкрапки — окремі прогони)")
    save(fig, "compare.png")


def seats() -> None:
    rows = [r for r in read("compare/runs.csv") if r["shape"] == "scarce"]
    fig, ax = plt.subplots(figsize=(6.3, 2.6))
    for x, (mode, label) in enumerate(MODES.items()):
        values = [int(r["enrolled"]) for r in rows if r["mode"] == mode]
        color = ORANGE if mode == "unprotected" else BLUE
        positions = [x + (i - (len(values) - 1) / 2) * 0.16 for i in range(len(values))]
        bars = ax.bar(positions, values, 0.14, color=color)
        ax.bar_label(bars, padding=2, fontsize=7, color=INK)
    capacity = int(rows[0]["capacity"])
    ax.axhline(capacity, color=INK, linewidth=0.8, linestyle=(0, (4, 3)))
    ax.text(1.01, capacity, f"місць {capacity}", transform=ax.get_yaxis_transform(), va="center", fontsize=8, color=MUTED)
    ax.set_xticks(range(len(MODES)), list(MODES.values()))
    ax.set_ylabel("записано після прогону\n(600 запитів, 5 прогонів)")
    ax.margins(y=0.18)
    save(fig, "seats.png")


def explain() -> None:
    rows = read("explain/runs.csv")
    fig, ax = plt.subplots(figsize=(6.3, 2.0))
    ax.grid(axis="x", color=GRID)
    ax.grid(axis="y", visible=False)
    labels = {"without_index": "без індексу", "with_index": "з індексом"}
    for y, (variant, color) in enumerate((("without_index", ORANGE), ("with_index", BLUE))):
        values = [float(r["execution_ms"]) for r in rows if r["variant"] == variant]
        median = statistics.median(values)
        ax.scatter(values, [y] * len(values), s=18, color=color, alpha=0.7)
        ax.text(median, y + 0.28, f"медіана {median:.2f} мс".replace(".", ","), ha="center", fontsize=8, color=INK)
    ax.set_xscale("log")
    ticks = [0.1, 0.2, 0.5, 1, 2, 5]
    ax.set_xticks(ticks, [f"{t:g}".replace(".", ",") for t in ticks])
    ax.minorticks_off()
    ax.set_xlim(0.09, 6)
    ax.set_yticks([0, 1], list(labels.values()))
    ax.set_ylim(-0.5, 1.75)
    ax.set_xlabel("час виконання запиту списку, мс (лог. шкала, 15 повторів)")
    save(fig, "explain.png")


if __name__ == "__main__":
    compare()
    seats()
    explain()
