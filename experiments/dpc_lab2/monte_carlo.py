"""Д2.1: Monte Carlo, the other method of the card, and its comparison with integration.

1. No-shows on the real schedule of the Web part (route /v1/forecasts/no-shows): the estimate against the exact
   mean of the binomial distribution for 10² … 10⁶ samples; the same answer for 1, 2 and 4 processes.
2. The same family of questions for the integral: the mean of λ at random points of [0; 5] times the length
   against the midpoint rule with as many nodes. Median of 20 seeds, error against F(b) − F(a).
"""

import math
import random

from common import client, experiment, median, write_csv, write_json

SAMPLES = (100, 1_000, 10_000, 100_000, 1_000_000)
BASE, PEAK, A, B = 30.0, 90.0, 0.0, 5.0


def no_shows(http, out) -> tuple[list[dict], dict]:
    rows = []
    for samples in SAMPLES:
        r = http.post("/v1/forecasts/no-shows", json={"samples": samples, "horizon_days": 60, "workers": 4}).json()
        total = r["total"]
        rows.append(
            {
                "samples": samples,
                "classes": len(r["classes"]),
                "estimate": total["mean"],
                "exact": total["exact_mean"],
                "abs_error": total["error"],
                "expected_error_scale": total["exact_stderr"],
                "error_in_stderrs": total["error"] / total["exact_stderr"],
                "wall_s": r["wall_s"],
            }
        )
        print(rows[-1], flush=True)
    write_csv(out / "no-shows.csv", rows)

    same = {}
    for workers in (1, 2, 4):
        times = []
        for _ in range(3):
            r = http.post(
                "/v1/forecasts/no-shows", json={"samples": 1_000_000, "horizon_days": 60, "workers": workers}
            ).json()
            times.append(r["wall_s"])
        same[workers] = {"answer": (r["classes"], r["total"]), "median_s": median(times)}
    answers_equal = same[1]["answer"] == same[2]["answer"] == same[4]["answer"]
    write_csv(
        out / "no-shows-workers.csv",
        [
            {
                "workers": w,
                "samples": 1_000_000,
                "median_s": v["median_s"],
                "speedup": same[1]["median_s"] / v["median_s"],
            }
            for w, v in same.items()
        ],
    )
    return rows, {
        "answers_equal_for_1_2_4_processes": answers_equal,
        "classes": [
            {k: c[k] for k in ("class_id", "title", "capacity")}
            | {
                "mean": c["no_shows"]["mean"],
                "exact": c["no_shows"]["exact_mean"],
                "free_place": c["free_place"]["estimate"],
                "free_place_exact": c["free_place"]["exact"],
            }
            for c in r["classes"]
        ],
    }


def intensity(t: float) -> float:
    return BASE + PEAK * math.sin(math.pi * t / 16) ** 2


def exact_integral() -> float:
    def f(t: float) -> float:
        return (BASE + PEAK / 2) * t - 4 * PEAK / math.pi * math.sin(math.pi * t / 8)

    return f(B) - f(A)


def against_quadrature(out) -> list[dict]:
    exact = exact_integral()
    rows = []
    for m in SAMPLES:
        mc_errors = []
        for seed in range(20):
            rng = random.Random(seed)
            mean = math.fsum(intensity(A + (B - A) * rng.random()) for _ in range(m)) / m
            mc_errors.append(abs(mean * (B - A) - exact) / exact)
        h = (B - A) / m
        midpoint = math.fsum(intensity(A + (i + 0.5) * h) for i in range(m)) * h
        rows.append(
            {
                "evaluations": m,
                "monte_carlo_median_error": median(mc_errors),
                "monte_carlo_max_error": max(mc_errors),
                "midpoint_error": abs(midpoint - exact) / exact,
            }
        )
        print(rows[-1], flush=True)
    write_csv(out / "against-quadrature.csv", rows)
    return rows


def slope(xs: list[float], ys: list[float]) -> float:
    lx, ly = [math.log10(x) for x in xs], [math.log10(y) for y in ys]
    mx, my = sum(lx) / len(lx), sum(ly) / len(ly)
    return sum((a - mx) * (b - my) for a, b in zip(lx, ly, strict=True)) / sum((a - mx) ** 2 for a in lx)


def main() -> None:
    with experiment("monte-carlo") as (out, env), client() as http:
        http.post("/v1/forecasts/no-shows", json={"samples": 1000, "horizon_days": 60})
        rows, extra = no_shows(http, out)
        versus = against_quadrature(out)
        mc_slope = slope([r["evaluations"] for r in versus], [r["monte_carlo_median_error"] for r in versus])
        quad = [r for r in versus if r["midpoint_error"] > 1e-13]
        quad_slope = slope([r["evaluations"] for r in quad], [r["midpoint_error"] for r in quad])
        checks = {
            "estimates_within_4_standard_errors": all(r["error_in_stderrs"] < 4 for r in rows),
            "same_answer_for_1_2_4_processes": extra["answers_equal_for_1_2_4_processes"],
            "monte_carlo_error_falls_as_n_to_minus_half": abs(mc_slope + 0.5) < 0.15,
            "midpoint_error_falls_as_n_to_minus_two": abs(quad_slope + 2) < 0.1,
            "midpoint_wins_at_the_largest_n": versus[-1]["midpoint_error"]
            < versus[-1]["monte_carlo_median_error"] / 1000,
        }
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "slopes": {"monte_carlo": mc_slope, "midpoint": quad_slope},
                "schedule": extra["classes"],
                "checks": checks,
                "passed": all(checks.values()),
            },
        )
        print({"mc_slope": mc_slope, "midpoint_slope": quad_slope}, checks)


if __name__ == "__main__":
    main()
