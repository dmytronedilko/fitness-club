"""Figure for the report of Web lab 3, from the CSV of the revocation experiment.

uv run --no-project --python 3.14 --with matplotlib python experiments/web_lab3/plots.py
"""

import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RESULTS = Path(__file__).resolve().parents[2] / "results" / "web-lab3"
BLUE, ORANGE, INK, MUTED = "#2a7de1", "#f2722f", "#1a1a1a", "#666666"


def main() -> None:
    summary = json.loads((RESULTS / "jwt-revocation" / "summary.json").read_text())
    rows = list(csv.DictReader((RESULTS / "jwt-revocation" / "timeline.csv").open()))
    fig, axes = plt.subplots(2, 1, figsize=(7.2, 3.6), sharex=True)
    for ax, (mode, title) in zip(axes, (("off", "без відкликання"), ("on", "з відкликанням")), strict=True):
        for y, instance in ((1, "app-a"), (0, "app-b")):
            for status, color, marker, label in ((200, BLUE, "o", "200, токен прийнято"), (401, ORANGE, "x", "401, відмова")):
                xs = [float(r["second"]) for r in rows if (r["revocation"], r["instance"], int(r["status"])) == (mode, instance, status)]
                ax.scatter(xs, [y] * len(xs), s=22, color=color, marker=marker, label=label if y else None, zorder=3)
        for x in (summary["logout_at_s"], summary["token_ttl_s"]):
            ax.axvline(x, color=MUTED, linewidth=0.8, linestyle="--", zorder=1)
        ax.set_yticks([0, 1], ["app-b", "app-a"], color=MUTED)
        ax.set_ylim(-0.6, 1.6)
        ax.set_title(title, loc="left", fontsize=10, color=INK)
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
        ax.tick_params(colors=MUTED)
    top = axes[0]
    top.text(summary["logout_at_s"] + 0.3, 1.33, "вихід", fontsize=9, color=MUTED)
    top.text(summary["token_ttl_s"] + 0.3, 1.33, "кінець строку дії", fontsize=9, color=MUTED)
    handles = [
        plt.Line2D([], [], linestyle="", marker="o", color=BLUE, label="200, токен прийнято"),
        plt.Line2D([], [], linestyle="", marker="x", color=ORANGE, label="401, відмова"),
    ]
    fig.legend(handles=handles, loc="lower center", ncols=2, frameon=False, fontsize=9)
    axes[-1].set_xlabel("секунд після видачі токена", color=MUTED)
    fig.tight_layout(rect=(0, 0.09, 1, 1))
    out = RESULTS / "figures"
    out.mkdir(exist_ok=True)
    fig.savefig(out / "jwt-revocation.png", dpi=170)
    print(out / "jwt-revocation.png")


if __name__ == "__main__":
    main()
