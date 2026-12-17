"""О2.4: one shared sum without a lock, with a lock, and local sums joined at the end.

Four processes add the terms of the same integral (n = 1 000 000, whole day, naive summation). The shared
sum is updated after every `portion` terms: the smaller the portion, the more often the processes write
the same number. `lost_sum` is what the shared sum has less than the sum of the local sums.
"""

from common import client, compute, experiment, median, spread, write_csv, write_json

N, WORKERS, REPEATS = 1_000_000, 4, 5
PORTIONS = (1, 16, 256, 4096)
MODES = ("none", "lock", "local")


def main() -> None:
    with experiment("shared-sum") as (out, env), client() as http:
        compute(http, a=0, b=16, n=1000, workers=4)  # the first request starts the forkserver
        runs = []
        for portion in PORTIONS:
            for repeat in range(1, REPEATS + 1):
                for mode in MODES:
                    r = compute(http, a=0, b=16, n=N, workers=WORKERS, order="naive", mode=mode, portion=portion)
                    runs.append(
                        {
                            "portion": portion,
                            "mode": mode,
                            "repeat": repeat,
                            "value": r["value"],
                            "relative_error": r["error"],
                            "tolerance": r["tolerance"],
                            "within_tolerance": r["within_tolerance"],
                            "lost_sum": r["lost_sum"] if r["lost_sum"] is not None else 0.0,
                            "lost_share": (r["lost_sum"] or 0.0) / r["reference"],
                            "wall_s": r["wall_s"],
                        }
                    )
                    print(runs[-1], flush=True)
        write_csv(out / "runs.csv", runs)

        table = []
        for portion in PORTIONS:
            for mode in MODES:
                mine = [r for r in runs if r["portion"] == portion and r["mode"] == mode]
                table.append(
                    {
                        "portion": portion,
                        "mode": mode,
                        "updates_of_the_shared_sum": N // portion if mode != "local" else 0,
                        "median_lost_share": median([r["lost_share"] for r in mine]),
                        "max_lost_share": max(r["lost_share"] for r in mine),
                        "median_relative_error": median([r["relative_error"] for r in mine]),
                        "within_tolerance": sum(r["within_tolerance"] for r in mine),
                        "runs": len(mine),
                        "median_wall_s": median([r["wall_s"] for r in mine]),
                        "wall_min_max_s": spread([r["wall_s"] for r in mine]),
                    }
                )
        write_csv(out / "table.csv", table)

        protected = [r for r in runs if r["mode"] in ("lock", "local")]
        lossy = [r for r in runs if r["mode"] == "none" and r["portion"] <= 16]
        checks = {
            "protected_modes_equal_the_reference": all(r["within_tolerance"] for r in protected),
            "no_lock_loses_updates_at_small_portions": all(r["lost_share"] > 1e-6 for r in lossy),
            "no_lock_misses_the_tolerance_at_portion_1": all(
                not r["within_tolerance"] for r in runs if r["mode"] == "none" and r["portion"] == 1
            ),
        }
        write_json(
            out / "summary.json",
            {"environment": env, "n": N, "workers": WORKERS, "checks": checks, "passed": all(checks.values())},
        )
        for row in table:
            print(row)
        print(checks)


if __name__ == "__main__":
    main()
