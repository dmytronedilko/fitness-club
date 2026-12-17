"""Figures of the DPC lab 3 report, drawn from the CSV files in results/dpc-lab3/.

    uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab3/plots.py

An experiment without results yet is skipped.
"""

import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parents[2] / "results" / "dpc-lab3"
OUT = RESULTS / "figures"
BLUE, ORANGE, GREEN = "#257de0", "#f47230", "#2f9e5b"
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


def in_flight() -> None:
    samples = read("in-flight/samples.csv")
    if not samples:
        return
    fig, (top, bottom) = plt.subplots(1, 2, figsize=(7.6, 3.0))
    for limit, color in ((2, BLUE), (8, ORANGE), (32, GREEN)):
        part = [r for r in samples if int(r["limit"]) == limit]
        top.plot(
            [float(r["t_s"]) for r in part],
            [int(r["in_flight"]) for r in part],
            color=color,
            lw=1.4,
            label=f"IN_FLIGHT_LIMIT = {limit}",
        )
        top.axhline(limit, color=color, lw=0.7, ls=(0, (4, 3)))
    top.set_xlabel("час від початку подачі, с")
    top.set_ylabel("задач Ray у польоті")
    top.legend(loc="center right")
    runs = read("in-flight/runs.csv")
    limits = sorted({int(r["limit"]) for r in runs})
    med = [statistics.median(float(r["per_second"]) for r in runs if int(r["limit"]) == v) for v in limits]
    bars = bottom.bar([str(v) for v in limits], med, color=[BLUE, ORANGE, GREEN][: len(limits)], width=0.5)
    bottom.bar_label(bars, fmt="%.1f", color=INK)
    bottom.set_xlabel("IN_FLIGHT_LIMIT")
    bottom.set_ylabel("проходів за секунду (медіана)")
    fig.tight_layout()
    save(fig, "in-flight.png")


def backpressure() -> None:
    rows = read("backpressure/runs.csv")
    if not rows:
        return
    delays = sorted({int(r["receiver_delay_ms"]) for r in rows})
    fig, axes = plt.subplots(1, 3, figsize=(8.4, 2.8))
    for ax, key, label, scale in (
        (axes[0], "per_second", "проходів за секунду", 1),
        (axes[1], "p95_total_ms", "p95 повного виконання, с", 0.001),
        (axes[2], "share_429", "частка 429, %", 100),
    ):
        med = [
            statistics.median(float(r[key]) for r in rows if int(r["receiver_delay_ms"]) == d) * scale for d in delays
        ]
        bars = ax.bar([f"{d} мс" for d in delays], med, color=[BLUE, ORANGE][: len(delays)], width=0.5)
        ax.bar_label(bars, fmt="%.1f", color=INK)
        ax.set_xlabel("затримка одержувача")
        ax.set_ylabel(label)
    fig.tight_layout()
    save(fig, "backpressure.png")


def actors() -> None:
    rows, cold = read("actors-vs-tasks/runs.csv"), read("actors-vs-tasks/cold.csv")
    if not rows:
        return
    fig, axes = plt.subplots(1, 3, figsize=(8.4, 2.8))
    for ax, data, key, label in (
        (axes[0], rows, "per_second", "проходів за секунду"),
        (axes[1], rows, "p95_total_ms", "p95 повного виконання, мс"),
        (axes[2], cold, "first_pass_s", "перший прохід після старту, с"),
    ):
        modes = ["tasks", "actors"]
        med = [statistics.median(float(r[key]) for r in data if r["mode"] == m) for m in modes]
        bars = ax.bar(["задачі", "актори"], med, color=[BLUE, ORANGE], width=0.5)
        ax.bar_label(bars, fmt="%.2f" if key == "first_pass_s" else "%.1f", color=INK)
        ax.set_ylabel(label)
    fig.tight_layout()
    save(fig, "actors-vs-tasks.png")


def ray_integral() -> None:
    rows = read("ray-integral/runs.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(4.8, 3.0))
    workers = sorted({int(r["workers"]) for r in rows})
    for backend, color, label in (
        ("processes", BLUE, "процеси контейнера compute"),
        ("ray", ORANGE, "задачі Ray на вузлах"),
    ):
        med = [
            statistics.median(float(r["wall_s"]) for r in rows if r["backend"] == backend and int(r["workers"]) == w)
            for w in workers
        ]
        ax.plot(workers, med, marker="o", color=color, lw=1.6, label=label)
    ax.set_xticks(workers)
    ax.set_xlabel("частин (процесів / задач)")
    ax.set_ylabel("час відповіді, с (медіана)")
    ax.legend()
    fig.tight_layout()
    save(fig, "ray-integral.png")


if __name__ == "__main__":
    in_flight()
    backpressure()
    actors()
    ray_integral()
