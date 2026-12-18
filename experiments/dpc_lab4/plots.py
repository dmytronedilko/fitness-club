"""Figures of the DPC lab 4 report, drawn from the CSV files in results/dpc-lab4/.

    uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab4/plots.py

An experiment without results yet is skipped.
"""

import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parents[2] / "results" / "dpc-lab4"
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


def med(rows: list[dict[str, str]], variant: str, key: str) -> float:
    return statistics.median(float(r[key]) for r in rows if r["variant"] == variant and r[key] != "")


def skew() -> None:
    rows = read("skew/runs.csv")
    if not rows:
        return
    names = ["baseline", "salt", "aqe", "aqe-split", "broadcast"]
    labels = ["без засобу", "соління", "AQE", "AQE (ефективний)", "broadcast"]
    colors = [GRAY, BLUE, ORANGE, GREEN, "#a05cc4"]
    fig, axes = plt.subplots(1, 3, figsize=(9.2, 3.0))
    shuffled = [n for n in names if n != "broadcast"]
    ratio = [med(rows, n, "join_max_records") / 1e6 for n in shuffled]
    bars = axes[0].bar(range(len(shuffled)), ratio, color=[colors[names.index(n)] for n in shuffled], width=0.6)
    axes[0].bar_label(bars, fmt="%.2f", color=INK)
    axes[0].set_xticks(range(len(shuffled)), [labels[names.index(n)] for n in shuffled], rotation=18, ha="right")
    axes[0].set_ylabel("записів у найбільшому завданні, млн")
    longest = [med(rows, n, "join_max_ms") / 1000 for n in shuffled]
    bars = axes[1].bar(range(len(shuffled)), longest, color=[colors[names.index(n)] for n in shuffled], width=0.6)
    axes[1].bar_label(bars, fmt="%.1f", color=INK)
    axes[1].set_xticks(range(len(shuffled)), [labels[names.index(n)] for n in shuffled], rotation=18, ha="right")
    axes[1].set_ylabel("найдовше завдання стадії, с")
    jobs = [med(rows, n, "job_s") for n in names]
    bars = axes[2].bar(range(len(names)), jobs, color=colors, width=0.6)
    axes[2].bar_label(bars, fmt="%.1f", color=INK)
    axes[2].set_xticks(range(len(names)), labels, rotation=18, ha="right")
    axes[2].set_ylabel("задача цілком, с (медіана з 5)")
    fig.tight_layout()
    save(fig, "skew.png")


def broadcast() -> None:
    rows = read("broadcast/runs.csv")
    if not rows:
        return
    fig, axes = plt.subplots(1, 2, figsize=(6.4, 2.8))
    names, labels = ["broadcast", "shuffle"], ["broadcast", "sort-merge"]
    jobs = [med(rows, n, "job_s") for n in names]
    bars = axes[0].bar(labels, jobs, color=[GREEN, ORANGE], width=0.5)
    axes[0].bar_label(bars, fmt="%.2f", color=INK)
    axes[0].set_ylabel("задача цілком, с (медіана з 5)")
    volume = [med(rows, n, "shuffle_read_mb") for n in names]
    bars = axes[1].bar(labels, volume, color=[GREEN, ORANGE], width=0.5)
    axes[1].bar_label(bars, fmt="%.1f", color=INK)
    axes[1].set_ylabel("прочитано після перемішування, МіБ")
    fig.tight_layout()
    save(fig, "broadcast.png")


def partitions() -> None:
    rows = read("partitions/runs.csv")
    if not rows:
        return
    names = ["p4", "p16", "p200", "p1000"]
    counts = [n[1:] for n in names]
    fig, axes = plt.subplots(1, 2, figsize=(6.8, 2.8))
    jobs = [med(rows, n, "job_s") for n in names]
    bars = axes[0].bar(counts, jobs, color=BLUE, width=0.55)
    axes[0].bar_label(bars, fmt="%.2f", color=INK)
    axes[0].set_xlabel("spark.sql.shuffle.partitions")
    axes[0].set_ylabel("задача цілком, с (медіана з 3)")
    longest = [med(rows, n, "join_max_ms") / 1000 for n in names]
    bars = axes[1].bar(counts, longest, color=ORANGE, width=0.55)
    axes[1].bar_label(bars, fmt="%.1f", color=INK)
    axes[1].set_xlabel("spark.sql.shuffle.partitions")
    axes[1].set_ylabel("найдовше завдання стадії з'єднання, с")
    fig.tight_layout()
    save(fig, "partitions.png")


def publish() -> None:
    rows = read("publish/readers.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(4.4, 2.8))
    labels = ["атомарна\nпублікація", "покажчик\nна місці"]
    ok = [int(r["responses"]) - int(r["torn"]) for r in rows]
    torn = [int(r["torn"]) for r in rows]
    ax.bar(labels, ok, color=GREEN, width=0.5, label="цілий звіт")
    ax.bar(labels, torn, bottom=ok, color=ORANGE, width=0.5, label="звіту немає")
    for index, value in enumerate(torn):
        ax.text(index, ok[index] + value + 8, f"розірваних: {value}", ha="center", color=INK)
    ax.set_ylabel("відповідей читачів")
    ax.legend(loc="lower right")
    fig.tight_layout()
    save(fig, "publish.png")


def executor_kill() -> None:
    rows = read("executor-kill/trials.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(5.2, 2.8))
    labels = ["без\nвідмови" if float(r["delay_s"]) == 0 else f"kill через\n{float(r['delay_s']):g} с" for r in rows]
    bars = ax.bar(labels, [float(r["job_s"]) for r in rows], color=[GRAY] + [ORANGE] * (len(rows) - 1), width=0.55)
    ax.bar_label(bars, fmt="%.1f", color=INK)
    ax.set_ylabel("задача цілком, с")
    fig.tight_layout()
    save(fig, "executor-kill.png")


if __name__ == "__main__":
    skew()
    broadcast()
    partitions()
    publish()
    executor_kill()
