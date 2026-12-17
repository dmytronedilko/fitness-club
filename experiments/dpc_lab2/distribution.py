"""Д2.3: one part per process (static) against many small parts taken in turn (dynamic).

`skew` makes node i cost 1 + skew·i/n evaluations of the same value, so the end of the interval is much
heavier than its start. With skew = 0 the parts are equal and the static split should be as good as any.
"""

from common import client, compute, experiment, median, spread, write_csv, write_json

N, REPEATS, WORKERS = 4_000_000, 5, 4


def main() -> None:
    with experiment("distribution") as (out, env), client() as http:
        compute(http, a=0, b=16, n=1000, workers=4)
        rows = []
        for skew in (0, 8):
            single = [compute(http, a=0, b=16, n=N, workers=1, skew=skew)["wall_s"] for _ in range(REPEATS)]
            rows.append(
                {
                    "skew": skew,
                    "workers": 1,
                    "distribution": "-",
                    "median_s": median(single),
                    "min_max_s": spread(single),
                }
            )
            for repeat in range(REPEATS):
                for distribution in ("static", "dynamic"):
                    r = compute(http, a=0, b=16, n=N, workers=WORKERS, skew=skew, distribution=distribution)
                    busy = [b["busy_s"] for b in r["busy"]]
                    rows.append(
                        {
                            "skew": skew,
                            "workers": WORKERS,
                            "distribution": distribution,
                            "repeat": repeat + 1,
                            "wall_s": r["wall_s"],
                            "busiest_s": max(busy),
                            "least_busy_s": min(busy),
                            "imbalance": max(busy) / (sum(busy) / len(busy)),
                            "chunks_per_process": "/".join(str(b["chunks"]) for b in r["busy"]),
                            "within_tolerance": r["within_tolerance"],
                        }
                    )
                    print(rows[-1], flush=True)
        write_csv(
            out / "runs.csv",
            [
                {
                    k: r.get(k, "")
                    for k in (
                        "skew",
                        "workers",
                        "distribution",
                        "repeat",
                        "wall_s",
                        "busiest_s",
                        "least_busy_s",
                        "imbalance",
                        "chunks_per_process",
                        "within_tolerance",
                        "median_s",
                        "min_max_s",
                    )
                }
                for r in rows
            ],
        )

        table = []
        for skew in (0, 8):
            t1 = next(r["median_s"] for r in rows if r["skew"] == skew and r["workers"] == 1)
            for distribution in ("static", "dynamic"):
                mine = [r for r in rows if r["skew"] == skew and r["distribution"] == distribution]
                walls = [r["wall_s"] for r in mine]
                table.append(
                    {
                        "skew": skew,
                        "distribution": distribution,
                        "median_s": median(walls),
                        "min_max_s": spread(walls),
                        "speedup": t1 / median(walls),
                        "efficiency": t1 / median(walls) / WORKERS,
                        "median_imbalance": median([r["imbalance"] for r in mine]),
                    }
                )
        write_csv(out / "table.csv", table)
        by = {(r["skew"], r["distribution"]): r for r in table}
        checks = {
            "all_within_tolerance": all(
                r["within_tolerance"] for r in rows if "within_tolerance" in r and r["within_tolerance"] != ""
            ),
            "dynamic_beats_static_on_uneven_parts": by[(8, "dynamic")]["median_s"] < by[(8, "static")]["median_s"],
            "static_is_unbalanced_on_uneven_parts": by[(8, "static")]["median_imbalance"] > 1.3,
        }
        write_json(
            out / "summary.json",
            {"environment": env, "n": N, "table": table, "checks": checks, "passed": all(checks.values())},
        )
        for row in table:
            print(row)
        print(checks)


if __name__ == "__main__":
    main()
