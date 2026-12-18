"""Figures of the DPC lab 5 report, drawn from the CSV files in results/dpc-lab5/.

    uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab5/plots.py

An experiment without results yet is skipped.
"""

import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parents[2] / "results" / "dpc-lab5"
OUT = RESULTS / "figures"
BLUE, ORANGE, GREEN, GRAY = "#257de0", "#f47230", "#2f9e5b", "#8a8a8a"
INK, MUTED, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"

plt.rcParams.update(
    {
        "figure.dpi": 180, "figure.facecolor": "white", "font.size": 9, "text.color": INK, "axes.labelcolor": MUTED,
        "axes.edgecolor": AXIS, "xtick.color": MUTED, "ytick.color": MUTED, "axes.spines.top": False,
        "axes.spines.right": False, "axes.grid": True, "axes.grid.axis": "y", "axes.axisbelow": True,
        "grid.color": GRID, "grid.linewidth": 0.6, "legend.frameon": False,
    }
)  # fmt: skip


def read(name: str) -> list[dict[str, str]]:
    path = RESULTS / name
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as file:
        return list(csv.DictReader(file))


def save(fig: plt.Figure, name: str) -> None:
    OUT.mkdir(exist_ok=True)
    fig.savefig(OUT / name, bbox_inches="tight", metadata={"Software": None})
    plt.close(fig)
    print(OUT / name)


def dedup() -> None:
    rows = read("dedup/progress.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(5.4, 2.9))
    for run, label, color in (("a", "без повторів, дедуплікація", BLUE), ("b", "з повторами, дедуплікація", GREEN),
                              ("c", "з повторами, без дедуплікації", ORANGE)):  # fmt: skip
        part = [r for r in rows if r["run"] == run]
        ax.plot([int(r["batch"]) for r in part], [int(r["state_rows"]) for r in part], color=color, lw=1.5, label=label)
    ax.set_xlabel("номер мікропакета (по 100 подій)")
    ax.set_ylabel("рядків стану (дедуплікація і вікна)")
    ax.legend(loc="upper left")
    fig.tight_layout()
    save(fig, "dedup-state.png")


def watermark() -> None:
    rows = read("watermark/delays.csv")
    if not rows:
        return
    shown = [r for r in rows if r["dedup"] == "on"]
    labels = [f"{r['delay_min']} хв" for r in shown]
    fig, axes = plt.subplots(1, 3, figsize=(8.8, 2.9))
    bars = axes[0].bar(labels, [float(r["dropped_share_pct"]) for r in shown], color=[ORANGE, GREEN], width=0.5)
    axes[0].bar_label(bars, fmt="%.1f", color=INK)
    axes[0].set_ylabel("відкинуто подій, %")
    axes[0].set_xlabel("затримка водяного знака")
    medians = [float(r["latency_median_min"]) for r in shown]
    bars = axes[1].bar(labels, medians, color=[ORANGE, GREEN], width=0.5)
    axes[1].bar_label(bars, fmt="%.1f", color=INK)
    axes[1].set_ylabel("запізнення вікна (час події), хв")
    axes[1].set_xlabel("затримка водяного знака")
    counted = [int(r["counted"]) for r in shown]
    bars = axes[2].bar(labels, counted, color=[ORANGE, GREEN], width=0.5)
    axes[2].bar_label(bars, fmt="%d", color=INK)
    axes[2].axhline(int(shown[0]["distinct_events"]), color=INK, lw=0.8, ls=(0, (4, 3)))
    axes[2].set_ylabel("пораховано подій (пунктир: усі)")
    axes[2].set_xlabel("затримка водяного знака")
    fig.tight_layout()
    save(fig, "watermark.png")


def recovery() -> None:
    rows = read("recovery/runs.csv")
    if not rows:
        return
    fig, (left, right) = plt.subplots(1, 2, figsize=(8.2, 2.9), gridspec_kw={"width_ratios": [4, 2.4]})
    labels = ["без відмови", "відмова,\nupsert", "відмова,\nнаївний запис", "kill -9,\nupsert"]
    values = [int(r["rows"]) for r in rows]
    bars = left.bar(labels, values, color=[GRAY, GREEN, ORANGE, GREEN], width=0.55)
    left.bar_label(bars, fmt="%d", color=INK)
    left.axhline(values[0], color=INK, lw=0.8, ls=(0, (4, 3)))
    left.set_ylabel("рядків у таблиці вікон (пунктир: еталон)")
    shown = rows[1:3]
    counted = [int(r["total_counted"]) for r in shown]
    bars = right.bar(["upsert", "наївний\nзапис"], counted, color=[GREEN, ORANGE], width=0.5)
    right.bar_label(bars, fmt="%d", color=INK)
    right.axhline(int(shown[0]["total_reference"]), color=INK, lw=0.8, ls=(0, (4, 3)))
    right.set_ylabel("сума in + out після відновлення")
    fig.tight_layout()
    save(fig, "recovery.png")


if __name__ == "__main__":
    dedup()
    watermark()
    recovery()
