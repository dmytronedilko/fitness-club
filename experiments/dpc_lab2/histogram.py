"""Д2.5: histogram of the length of a stay, in parts, against the sequential computation.

2 000 000 stays (the model of `histogram.py` of the service, seed 20260101), bins of 15 minutes. The route
is asked for 1, 2 and 4 processes five times each; the answer is compared with the counts that this script
makes itself in one process, with no multiprocessing.
"""

import time

from common import client, experiment, median, spread, write_csv, write_json

N, BIN, SEED, ROUNDS = 2_000_000, 15, 20260101, 5


def main() -> None:
    from fitclub.compute import histogram

    with experiment("histogram") as (out, env), client() as http:
        began = time.monotonic()
        counts, minutes = histogram.sequential("generated", N, BIN, SEED)
        sequential_s = time.monotonic() - began
        expected = [{"from": key, "to": key + BIN, "count": counts[key]} for key in sorted(counts)]

        params = {"n": N, "bin": BIN, "seed": SEED}
        http.get("/v1/histogram", params={**params, "workers": 4, "n": 1000})
        rows = []
        for round_no in range(1, ROUNDS + 1):
            for workers in (1, 2, 4):
                r = http.get("/v1/histogram", params={**params, "workers": workers}).json()
                rows.append(
                    {
                        "round": round_no,
                        "workers": workers,
                        "wall_s": r["wall_s"],
                        "equals_sequential": r["histogram"] == expected
                        and r["minutes_sum"] == minutes
                        and r["total"] == N,
                        "merge_s": r["phases"]["merge_s"],
                    }
                )
        write_csv(out / "runs.csv", rows)
        write_csv(out / "histogram.csv", expected)

        t1 = median([r["wall_s"] for r in rows if r["workers"] == 1])
        table = []
        for workers in (1, 2, 4):
            walls = [r["wall_s"] for r in rows if r["workers"] == workers]
            table.append(
                {
                    "workers": workers,
                    "median_s": median(walls),
                    "min_max_s": spread(walls),
                    "speedup": t1 / median(walls),
                    "efficiency": t1 / median(walls) / workers,
                }
            )
        write_csv(out / "table.csv", table)
        summary = {
            "environment": env,
            "n": N,
            "bin_minutes": BIN,
            "bins": len(expected),
            "sequential_in_this_process_s": sequential_s,
            "mean_stay_minutes": minutes / N,
            "table": table,
            "passed": all(r["equals_sequential"] for r in rows) and t1 >= 1.0,
        }
        write_json(out / "summary.json", summary)
        for row in table:
            print(row)
        print(summary["passed"])


if __name__ == "__main__":
    main()
