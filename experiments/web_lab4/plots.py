"""Figures for the report of Web lab 4, from the CSV files of the experiments.

uv run --no-project --python 3.14 --with matplotlib python experiments/web_lab4/plots.py
"""

import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RESULTS = Path(__file__).resolve().parents[2] / "results" / "web-lab4"
BLUE, ORANGE, INK, MUTED = "#2a7de1", "#f2722f", "#1a1a1a", "#666666"


def table(name: str, file: str) -> list[dict]:
    return list(csv.DictReader((RESULTS / name / file).open(encoding="utf-8")))


def style(ax) -> None:
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    ax.tick_params(colors=MUTED)


def save(fig, name: str) -> None:
    out = RESULTS / "figures"
    out.mkdir(exist_ok=True)
    fig.savefig(out / name, dpi=170)
    print(out / name)


def skip_locked() -> None:
    rows = table("skip-locked", "runs.csv")
    fig, ax = plt.subplots(figsize=(5.6, 3.0))
    xs = [int(r["publishers"]) for r in rows]
    ys = [float(r["rows_per_second"]) for r in rows]
    ax.bar(xs, ys, color=BLUE, width=0.55)
    for x, y in zip(xs, ys, strict=True):
        ax.text(x, y + max(ys) * 0.02, f"{y:,.0f}".replace(",", " "), ha="center", fontsize=9, color=INK)
    ax.set_xticks(xs, [f"{x}" for x in xs])
    ax.set_xlabel("кількість publisher", color=MUTED)
    ax.set_ylabel("подій на секунду", color=MUTED)
    ax.set_ylim(0, max(ys) * 1.15)
    style(ax)
    fig.tight_layout()
    save(fig, "skip-locked.png")


def polling() -> None:
    rows = table("polling", "polls.csv")
    fig, axes = plt.subplots(1, 2, figsize=(7.2, 3.0))
    for ax, field, title in (
        (axes[0], "requests", "запитів на операцію"),
        (axes[1], "learned_after_s", "секунд від завершення до відповіді клієнту"),
    ):
        for x, (client, color) in enumerate((("Retry-After", BLUE), ("every 100 ms", ORANGE))):
            values = [float(r[field]) for r in rows if r["client"] == client]
            ax.scatter([x] * len(values), values, s=20, color=color, alpha=0.75, zorder=3)
            ax.hlines(sum(values) / len(values), x - 0.28, x + 0.28, color=INK, linewidth=1.4, zorder=4)
        ax.set_xticks([0, 1], ["за Retry-After", "кожні 100 мс"])
        ax.set_xlim(-0.6, 1.6)
        ax.set_ylim(bottom=0)
        ax.set_title(title, loc="left", fontsize=9, color=INK)
        style(ax)
    fig.text(0.01, 0.01, "крапка — одна операція, риска — середнє", ha="left", fontsize=8, color=MUTED)
    fig.tight_layout(rect=(0, 0.04, 1, 1))
    save(fig, "polling.png")


def worker_fault() -> None:
    rows = table("worker-fault", "trials.csv")
    fig, ax = plt.subplots(figsize=(6.4, 3.0))
    for series, color, label in (("accepted", BLUE, "симулятор прийняв"), ("rejected", ORANGE, "симулятор відмовив")):
        mine = [r for r in rows if r["series"] == series]
        ax.scatter(
            [int(r["trial"]) for r in mine],
            [float(r["seconds_to_final"]) for r in mine],
            s=36,
            color=color,
            label=label,
            zorder=3,
        )
    ax.set_xlabel("номер досліду в серії", color=MUTED)
    ax.set_ylabel("секунд до кінцевого стану", color=MUTED)
    ax.set_ylim(bottom=0)
    ax.legend(frameon=False, fontsize=9)
    style(ax)
    fig.tight_layout()
    save(fig, "worker-fault.png")


def main() -> None:
    json.loads((RESULTS / "skip-locked" / "summary.json").read_text())  # fail early without results
    skip_locked()
    polling()
    worker_fault()


if __name__ == "__main__":
    main()
