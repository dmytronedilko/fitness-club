"""Figures of the DPC lab 1 report, drawn from the CSV files in results/dpc-lab1/.

    uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab1/plots.py

An experiment without results yet is skipped.
"""

import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

RESULTS = Path(__file__).resolve().parents[2] / "results" / "dpc-lab1"
OUT = RESULTS / "figures"
BLUE, ORANGE = "#257de0", "#f47230"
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
    with (RESULTS / name).open(encoding="utf-8") as file:
        return list(csv.DictReader(file))


def save(fig: plt.Figure, name: str) -> None:
    OUT.mkdir(exist_ok=True)
    fig.savefig(OUT / name, bbox_inches="tight", metadata={"Software": None})
    plt.close(fig)
    print(OUT / name)


def race() -> None:
    rows = read("race/runs.csv")
    fig, ax = plt.subplots(figsize=(6.3, 2.8))
    width = 0.38
    for offset, mode, color, label in (
        (-0.2, "unprotected", ORANGE, "без критичної секції"),
        (0.2, "locked", BLUE, "з критичною секцією"),
    ):
        runs = [r for r in rows if r["mode"] == mode]
        values = [int(r["inside"]) for r in runs]
        bars = ax.bar([int(r["run"]) + offset for r in runs], values, width, color=color, label=label)
        ax.bar_label(bars, padding=2, fontsize=8, color=INK)
    capacity = int(rows[0]["capacity"])
    ax.axhline(capacity, color=INK, linewidth=0.8, linestyle=(0, (4, 3)))
    label = f"місткість {capacity}"
    ax.text(1.01, capacity, label, transform=ax.get_yaxis_transform(), va="center", fontsize=8, color=MUTED)
    ax.set_xticks(range(1, 6))
    ax.set_xlabel("прогін (200 одночасних входів)")
    ax.set_ylabel("людей у залі після прогону")
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1), ncols=2, fontsize=8)
    save(fig, "race.png")


def overload() -> None:
    queue, health = read("overload/queue.csv"), read("overload/health.csv")
    fig, (top, bottom) = plt.subplots(2, 1, figsize=(6.3, 4.2), sharex=True, height_ratios=(1, 1.3))
    top.plot([float(r["t_s"]) for r in queue], [int(r["queue_length"]) for r in queue], color=BLUE, linewidth=1.6)
    top.set_ylabel("запитів у черзі")
    top.set_ylim(0, None)
    top.set_title("Довжина черги (місткість 50)", loc="left", fontsize=9)
    t = [float(r["t_s"]) for r in health]
    ms = [float(r["latency_ms"]) for r in health]
    bottom.scatter(t, ms, s=7, color=BLUE, linewidths=0)
    bottom.axhline(100, color=INK, linewidth=0.8, linestyle=(0, (4, 3)))
    bottom.text(1.01, 100, "100 мс", transform=bottom.get_yaxis_transform(), va="center", fontsize=8, color=MUTED)
    bottom.set_yscale("log")
    bottom.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:g}"))
    bottom.set_ylabel("час відповіді, мс (лог. шкала)")
    bottom.set_xlabel("час від початку навантаження, с")
    bottom.set_title("Кожна проба GET /health", loc="left", fontsize=9)
    save(fig, "overload.png")


def little() -> None:
    rows = read("little/little.csv")
    fig, ax = plt.subplots(figsize=(6.3, 2.8))
    width = 0.38
    for offset, key, color, label in (
        (-0.2, "L_measured", BLUE, "L, виміряна за /metrics"),
        (0.2, "lambda_W", ORANGE, "λ·W, за часом запитів"),
    ):
        bars = ax.bar(
            [i + offset for i in range(len(rows))], [float(r[key]) for r in rows], width, color=color, label=label
        )
        ax.bar_label(bars, fmt="%.2f", padding=2, fontsize=8, color=INK)
    ax.set_xticks(range(len(rows)), [f"{r['target_rate']} запити/с" for r in rows])
    ax.set_xlabel("інтенсивність надходження")
    ax.set_ylabel("запитів у системі")
    ax.legend(loc="lower left", bbox_to_anchor=(0, 1), ncols=2, fontsize=8)
    save(fig, "little.png")

    requests = [r for r in read("little/requests.csv") if r["status"] == "202"]
    rates = sorted({int(r["rate"]) for r in requests})
    fig, axes = plt.subplots(1, 3, figsize=(6.3, 2.6))
    panels = (
        ("queue_wait_ms", "очікування в черзі"),
        ("processing_ms", "оброблення"),
        ("http_ms", "відповідь HTTP 202"),
    )
    for ax, (key, title) in zip(axes, panels, strict=True):
        data = [[float(r[key]) for r in requests if int(r["rate"]) == rate] for rate in rates]
        ax.boxplot(
            data,
            tick_labels=[str(rate) for rate in rates],
            showfliers=False,
            widths=0.5,
            boxprops={"color": BLUE},
            whiskerprops={"color": BLUE},
            capprops={"color": BLUE},
            medianprops={"color": INK},
        )
        ax.set_title(title, fontsize=9)
        ax.set_xlabel("запитів/с")
        ax.set_ylim(0, None)
    axes[0].set_ylabel("мс")
    fig.tight_layout()
    save(fig, "intervals.png")


def models() -> None:
    rows = read("models/runs.csv")
    sizes = sorted({int(r["workers"]) for r in rows})
    fig, axes = plt.subplots(1, len(sizes), figsize=(6.3, 2.8))
    for ax, workers in zip(axes, sizes, strict=True):
        for x, model, color in ((0, "threads", BLUE), (1, "async", ORANGE)):
            values = [float(r["per_second"]) for r in rows if int(r["workers"]) == workers and r["model"] == model]
            median = statistics.median(values)
            bar = ax.bar(x, median, 0.6, color=color)
            ax.scatter([x] * len(values), values, s=12, color=INK, zorder=3)
            ax.bar_label(bar, labels=[f"{median:.1f}"], label_type="center", color="white", fontsize=8)
        ax.set_xticks((0, 1), ("потоки", "asyncio"))
        ax.set_title(f"{workers} обробники" if workers < 5 else f"{workers} обробники", fontsize=9)
        ax.set_ylim(0, None)
    axes[0].set_ylabel("запитів/с (стовпчик — медіана,\nкрапки — окремі прогони)")
    fig.tight_layout()
    save(fig, "models.png")


if __name__ == "__main__":
    for name, draw in (("race", race), ("overload", overload), ("little", little), ("models", models)):
        if (RESULTS / name / "summary.json").exists():
            draw()
        else:
            print(f"skipped {name}: no results yet")
