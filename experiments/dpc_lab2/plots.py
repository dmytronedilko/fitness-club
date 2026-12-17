"""Figures of the DPC lab 2 report, drawn from the CSV files in results/dpc-lab2/.

    uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab2/plots.py

An experiment without results yet is skipped.
"""

import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parents[2] / "results" / "dpc-lab2"
OUT = RESULTS / "figures"
BLUE, ORANGE, GREEN = "#257de0", "#f47230", "#2f9e5b"
INK, MUTED, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"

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


def accuracy() -> None:
    rows = read("accuracy/part-of-day.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6.3, 3.0))
    for method, color, label in (
        ("midpoint", BLUE, "середніх (порядок 2)"),
        ("trapezoid", ORANGE, "трапецій (порядок 2)"),
        ("simpson", GREEN, "Сімпсона (порядок 4)"),
    ):
        mine = [r for r in rows if r["method"] == method and float(r["relative_error"]) > 0]
        ax.plot([int(r["n"]) for r in mine], [float(r["relative_error"]) for r in mine], marker="o", ms=3.5, color=color, label=label)
    ax.set_xscale("log", base=2)
    ax.set_yscale("log")
    ax.grid(axis="x", visible=False)
    ax.set_xlabel("кількість частин n, проміжок [0; 5]")
    ax.set_ylabel("відносна похибка")
    ax.legend(title="метод", loc="lower left")
    save(fig, "accuracy.png")


def speedup() -> None:
    rows = read("speedup/speedup.csv")
    if not rows:
        return
    fig, (left, right) = plt.subplots(1, 2, figsize=(6.3, 2.8))
    workers = [int(r["workers"]) for r in rows]
    left.plot([1, 4], [1, 4], color=AXIS, linestyle=(0, (4, 3)), label="ідеально")
    left.plot(workers, [float(r["speedup"]) for r in rows], marker="o", color=BLUE, label="виміряно")
    left.set_xticks(workers)
    left.set_xlabel("процесів p")
    left.set_ylabel("прискорення Sp")
    left.legend(loc="upper left")

    start = [float(r["start_s"]) for r in rows]
    compute = [float(r["compute_s"]) for r in rows]
    collect = [float(r["collect_and_merge_s"]) for r in rows]
    positions = range(len(rows))
    right.bar(positions, compute, color=BLUE, label="обчислення")
    right.bar(positions, start, bottom=compute, color=ORANGE, label="запуск процесів")
    right.bar(positions, collect, bottom=[a + b for a, b in zip(compute, start, strict=True)], color=GREEN, label="збирання сум")
    right.set_xticks(list(positions), [str(w) for w in workers])
    right.set_xlabel("процесів p")
    right.set_ylabel("медіана часу, с")
    right.legend(loc="upper right")
    fig.tight_layout()
    save(fig, "speedup.png")


def control() -> None:
    rows = read("speedup/control.csv")
    parallel = read("speedup/speedup.csv")
    if not rows or not parallel:
        return
    fig, ax = plt.subplots(figsize=(6.3, 2.8))
    ks = [int(r["concurrent_requests"]) for r in rows]
    ax.plot(ks, [float(r["efficiency_of_the_cores"]) for r in rows], marker="o", color=ORANGE, label="p окремих запитів по 1 процесу")
    ax.plot([int(r["workers"]) for r in parallel], [float(r["efficiency"]) for r in parallel], marker="s", color=BLUE, label="один запит на p процесів (Ep)")
    ax.set_ylim(0.5, 1.05)
    ax.set_xticks(ks)
    ax.set_xlabel("одночасно завантажених ядер p")
    ax.set_ylabel("частка швидкості одного ядра")
    ax.legend(loc="lower left")
    save(fig, "control.png")


def shared_sum() -> None:
    rows = read("shared-sum/table.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6.3, 2.8))
    portions = sorted({int(r["portion"]) for r in rows})
    ax.bar(
        range(len(portions)),
        [float(next(r for r in rows if int(r["portion"]) == p and r["mode"] == "none")["median_lost_share"]) * 100 for p in portions],
        color=ORANGE,
    )
    ax.set_xticks(range(len(portions)), [f"{p}\n{1_000_000 // p:,} опн.".replace(",", " ") for p in portions])
    ax.set_xlabel("доданків між оновленнями спільної суми (опн. — оновлень на прогін)")
    ax.set_ylabel("втрачено від суми, %")
    save(fig, "shared-sum.png")


def distribution() -> None:
    rows = read("distribution/table.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6.3, 2.8))
    for offset, distribution, color, label in ((-0.2, "static", ORANGE, "статичний поділ"), (0.2, "dynamic", BLUE, "динамічний поділ")):
        mine = [r for r in rows if r["distribution"] == distribution]
        bars = ax.bar([i + offset for i in range(len(mine))], [float(r["median_s"]) for r in mine], 0.38, color=color, label=label)
        ax.bar_label(bars, fmt="%.2f", padding=2, fontsize=8, color=INK)
    ax.set_xticks(range(2), ["рівні частини (skew 0)", "нерівні частини (skew 8)"])
    ax.set_ylabel("медіана часу, с")
    ax.legend(loc="upper left")
    save(fig, "distribution.png")


def monte_carlo() -> None:
    rows = read("monte-carlo/against-quadrature.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6.3, 3.0))
    xs = [int(r["evaluations"]) for r in rows]
    ax.plot(xs, [float(r["monte_carlo_median_error"]) for r in rows], marker="o", ms=3.5, color=ORANGE, label="Монте-Карло, медіана 20 запусків")
    ax.plot(xs, [float(r["midpoint_error"]) for r in rows], marker="o", ms=3.5, color=BLUE, label="метод середніх")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.grid(axis="x", visible=False)
    ax.set_xlabel("обчислень λ(t)")
    ax.set_ylabel("відносна похибка")
    ax.legend(loc="lower left")
    save(fig, "monte-carlo.png")


def richardson() -> None:
    rows = read("richardson/runs.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6.3, 3.0))
    mine = [r for r in rows if r["method"] == "midpoint"]
    ns = [int(r["n"]) for r in mine]
    ax.plot(ns, [float(r["error_n"]) for r in mine], marker="o", ms=3.5, color=ORANGE, label="I(n)")
    ax.plot(ns, [float(r["error_2n"]) for r in mine], marker="o", ms=3.5, color=BLUE, label="I(2n)")
    ax.plot(ns, [float(r["error_extrapolated"]) for r in mine], marker="o", ms=3.5, color=GREEN, label="за Річардсоном")
    ax.set_xscale("log", base=2)
    ax.set_yscale("log")
    ax.grid(axis="x", visible=False)
    ax.set_xlabel("n, метод середніх, проміжок [0; 5]")
    ax.set_ylabel("відносна похибка")
    ax.legend(loc="lower left")
    save(fig, "richardson.png")


def histogram() -> None:
    rows = read("histogram/histogram.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6.3, 2.8))
    ax.bar([int(r["from"]) + 7.5 for r in rows], [int(r["count"]) for r in rows], width=14, color=BLUE)
    ax.set_xlabel("тривалість перебування, хв")
    ax.set_ylabel("візитів")
    save(fig, "histogram.png")


def cancel() -> None:
    rows = read("cancel/runs.csv")
    if not rows:
        return
    fig, ax = plt.subplots(figsize=(6.3, 2.6))
    delays = sorted({float(r["cancel_after_s"]) for r in rows})
    for i, delay in enumerate(delays):
        values = [float(r["no_active_parts_after_s"]) * 1000 for r in rows if float(r["cancel_after_s"]) == delay]
        ax.scatter([i] * len(values), values, color=BLUE, s=16, alpha=0.8)
        ax.plot([i - 0.2, i + 0.2], [statistics.median(values)] * 2, color=INK, linewidth=1)
    ax.axhline(1000, color=ORANGE, linewidth=1, linestyle=(0, (4, 3)))
    ax.text(len(delays) - 0.5, 1000, " межа 1 с", color=ORANGE, va="bottom", ha="right", fontsize=8)
    ax.set_yscale("log")
    ax.set_ylim(1, 2500)
    ax.set_xticks(range(len(delays)), [f"{d:g} с" for d in delays])
    ax.set_xlabel("скасування через … після початку розрахунку")
    ax.set_ylabel("до нуля частин, мс (log)")
    save(fig, "cancel.png")


if __name__ == "__main__":
    for draw in (accuracy, speedup, control, shared_sum, distribution, monte_carlo, richardson, histogram, cancel):
        draw()
