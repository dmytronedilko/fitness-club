"""Figures for the report of Web lab 5, from the CSV files of the experiments.

uv run --no-project --python 3.14 --with matplotlib python experiments/web_lab5/plots.py
"""

import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RESULTS = Path(__file__).resolve().parents[2] / "results" / "web-lab5"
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


def memory() -> None:
    rows = table("connections", "memory.csv")
    xs = [int(r["connections"]) for r in rows]
    ys = [(float(r["memory_a_mib"]) + float(r["memory_b_mib"])) / 2 for r in rows]
    fig, ax = plt.subplots(figsize=(5.6, 3.0))
    ax.plot(xs, ys, color=BLUE, linewidth=2, marker="o", markersize=7)
    for x, y in zip(xs, ys, strict=True):
        ax.text(x, y + 1.2, f"{y:.1f}", ha="center", fontsize=9, color=INK)
    ax.set_xlabel("з'єднань на всіх шлюзах", color=MUTED)
    ax.set_ylabel("пам'ять одного шлюзу, МіБ", color=MUTED)
    ax.set_ylim(0, max(ys) * 1.2)
    style(ax)
    fig.tight_layout()
    save(fig, "memory.png")


def slow_client() -> None:
    rows = table("slow-client", "sizes.csv")
    xs = list(range(len(rows)))
    fig, ax = plt.subplots(figsize=(5.6, 3.0))
    limits = [int(r["ws_buffer"]) for r in rows]
    seen = [int(r["queue_depth_max_seen"]) for r in rows]
    ax.bar([x - 0.2 for x in xs], limits, width=0.4, color="#c8d7ee", label="межа WS_BUFFER")
    ax.bar([x + 0.2 for x in xs], seen, width=0.4, color=BLUE, label="найбільша черга за дослід")
    for x, y in zip(xs, seen, strict=True):
        ax.text(x + 0.2, y + 5, str(y), ha="center", fontsize=9, color=INK)
    ax.set_xticks(xs, [f"WS_BUFFER = {n}" for n in limits])
    ax.set_ylabel("кадрів у черзі з'єднання", color=MUTED)
    ax.legend(frameon=False, fontsize=9, loc="upper left")
    style(ax)
    fig.tight_layout()
    save(fig, "slow-client.png")


def routing() -> None:
    rows = table("routing", "delivery_modes.csv")
    fig, ax = plt.subplots(figsize=(5.6, 3.0))
    names = {"fanout": "кожен шлюз читає все", "routed": "маршрутизатор"}
    xs = list(range(len(rows)))
    read = [int(r["events_read_by_gateway_a"]) + int(r["events_read_by_gateway_b"]) for r in rows]
    queued = [int(r["frames_queued_a"]) + int(r["frames_queued_b"]) for r in rows]
    ax.bar([x - 0.2 for x in xs], read, width=0.4, color=ORANGE, label="подій прочитано шлюзами")
    ax.bar([x + 0.2 for x in xs], queued, width=0.4, color=BLUE, label="кадрів поставлено в черги")
    for x, a, b in zip(xs, read, queued, strict=True):
        ax.text(x - 0.2, a + 5, str(a), ha="center", fontsize=9, color=INK)
        ax.text(x + 0.2, b + 5, str(b), ha="center", fontsize=9, color=INK)
    ax.set_xticks(xs, [names[r["mode"]] for r in rows])
    ax.set_ylim(0, max(read) * 1.25)
    ax.legend(frameon=False, fontsize=9, loc="upper right")
    style(ax)
    fig.tight_layout()
    save(fig, "routing.png")


def retention() -> None:
    rows = table("retention", "retention.csv")
    xs = [int(r["retention_s"]) for r in rows]
    ys = [float(r["first_410_after_s"]) for r in rows]
    fig, ax = plt.subplots(figsize=(5.6, 3.0))
    ax.plot([0, max(xs) + 5], [0, max(xs) + 5], color=MUTED, linestyle="--", linewidth=1, label="час зберігання")
    ax.plot(xs, ys, color=BLUE, linewidth=2, marker="o", markersize=7, label="перша відповідь 410")
    for x, y in zip(xs, ys, strict=True):
        ax.text(x, y + 1.5, f"{y:.1f} с", ha="center", fontsize=9, color=INK)
    ax.set_xlabel("NOTIFICATION_RETENTION_S, с", color=MUTED)
    ax.set_ylabel("секунд від запису до 410", color=MUTED)
    ax.legend(frameon=False, fontsize=9, loc="upper left")
    style(ax)
    fig.tight_layout()
    save(fig, "retention.png")


if __name__ == "__main__":
    memory()
    slow_client()
    routing()
    retention()
