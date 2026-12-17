"""О2.1 and О2.2: the integral for 1, 2 and 4 processes, and what the error of the rules looks like.

1. The main task: the whole day [0; 16] with 20 000 000 parts for 1, 2 and 4 processes.
2. The whole day for few parts: the rules are exact up to rounding (λ is a trigonometric polynomial
   of the period 16 and a rule with equal steps is exact on a whole period).
3. A part of the day [0; 5], where the error of the method is far above rounding: n and 2n, the ratio
   of the errors and the order it gives; the bound of the method from the second derivative.
4. Another test function (e^x on [0; 1]) for the order of convergence, in this process.
"""

import math

from common import client, compute, experiment, write_csv, write_json

METHODS = ("midpoint", "trapezoid", "simpson")
EXPECTED_ORDER = {"midpoint": 2, "trapezoid": 2, "simpson": 4}


def main_task(http, out) -> list[dict]:
    rows = []
    for method in METHODS:
        for workers in (1, 2, 4):
            r = compute(http, a=0, b=16, n=20_000_000, workers=workers, method=method, order="pairwise")
            rows.append(
                {
                    "method": method,
                    "workers": workers,
                    "n": r["n"],
                    "value": repr(r["value"]),
                    "reference": repr(r["reference"]),
                    "relative_error": r["error"],
                    "tolerance": r["tolerance"],
                    "within_tolerance": r["within_tolerance"],
                    "wall_s": round(r["wall_s"], 3),
                }
            )
            print(rows[-1], flush=True)
    write_csv(out / "main-task.csv", rows)
    return rows


def whole_day(http, out) -> list[dict]:
    rows = []
    for method in METHODS:
        for n in (1, 2, 4, 8, 16, 64, 256, 1024, 4096):
            if method == "simpson" and n % 2:
                continue
            r = compute(http, a=0, b=16, n=n, workers=1, method=method, order="kahan")
            rows.append({"method": method, "n": n, "relative_error": r["error"], "abs_error": r["abs_error"]})
    write_csv(out / "whole-day.csv", rows)
    return rows


def part_of_day(http, out) -> list[dict]:
    rows = []
    for method in METHODS:
        previous = None
        for n in (20 * 2**k for k in range(0, 9)):
            r = compute(http, a=0, b=5, n=n, workers=2, method=method, order="kahan")
            row = {
                "method": method,
                "n": n,
                "relative_error": r["error"],
                "method_bound": r["method_error_bound"],
                "ratio_to_previous": "" if not previous or not r["error"] else previous / r["error"],
                "observed_order": "" if not previous or not r["error"] else math.log2(previous / r["error"]),
            }
            rows.append(row)
            previous = r["error"]
    write_csv(out / "part-of-day.csv", rows)
    return rows


def other_function(out) -> list[dict]:
    """∫₀¹ eˣ dx = e − 1 with the three rules, in one process: the same rules on a function that is not periodic."""
    exact = math.e - 1

    def run(method: str, n: int) -> float:
        h = 1.0 / n
        if method == "midpoint":
            total = math.fsum(math.exp((i + 0.5) * h) for i in range(n))
        elif method == "trapezoid":
            total = math.fsum(math.exp(i * h) for i in range(1, n)) + (1 + math.e) / 2
        else:
            total = (
                1
                + math.e
                + 4 * math.fsum(math.exp(i * h) for i in range(1, n, 2))
                + 2 * math.fsum(math.exp(i * h) for i in range(2, n, 2))
            ) / 3
        return abs(total * h - exact) / exact

    rows = []
    for method in METHODS:
        previous = None
        for n in (4 * 2**k for k in range(0, 9)):
            error = run(method, n)
            rows.append(
                {
                    "method": method,
                    "n": n,
                    "relative_error": error,
                    "observed_order": "" if previous is None else math.log2(previous / error),
                }
            )
            previous = error
    write_csv(out / "other-function.csv", rows)
    return rows


def main() -> None:
    with experiment("accuracy") as (out, env), client() as http:
        main_rows = main_task(http, out)
        day_rows = whole_day(http, out)
        part_rows = part_of_day(http, out)
        other_rows = other_function(out)

        def orders(rows: list[dict], method: str, last: int = 4) -> list[float]:
            return [r["observed_order"] for r in rows if r["method"] == method and r["observed_order"] != ""][:last]

        checks = {
            "main_task_within_tolerance": all(r["within_tolerance"] for r in main_rows),
            "whole_day_is_rounding_only": all(
                r["relative_error"] < 1e-13 for r in day_rows if r["n"] >= (4 if r["method"] == "simpson" else 2)
            ),
            "orders_on_a_part_of_the_day": all(
                abs(o - EXPECTED_ORDER[m]) < 0.15 for m in METHODS for o in orders(part_rows, m)
            ),
            "orders_on_another_function": all(
                abs(o - EXPECTED_ORDER[m]) < 0.15 for m in METHODS for o in orders(other_rows, m, 4)
            ),
            "bound_covers_error": all(r["relative_error"] <= r["method_bound"] * 1.0000001 for r in part_rows),
        }
        write_json(out / "summary.json", {"environment": env, "checks": checks, "passed": all(checks.values())})
        print(checks)


if __name__ == "__main__":
    main()
