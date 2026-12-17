"""Д2.2: Richardson extrapolation: (2ᵖ·I(2n) − I(n)) / (2ᵖ − 1) from two results of a rule of order p.

A part of the day [0; 5], where the error of the method is far above rounding. For the trapezoid rule the
extrapolation must be the same as Simpson's rule with 2n parts.
"""

import math

from common import client, compute, experiment, write_csv, write_json


def main() -> None:
    with experiment("richardson") as (out, env), client() as http:
        rows = []
        for method in ("midpoint", "trapezoid", "simpson"):
            previous = None
            for n in (20 * 2**k for k in range(0, 6)):
                r = compute(http, a=0, b=5, n=n, workers=2, method=method, order="kahan", richardson=True)
                rich = r["richardson"]
                rows.append(
                    {
                        "method": method,
                        "n": n,
                        "error_n": rich["errors"][0],
                        "error_2n": rich["errors"][1],
                        "error_extrapolated": rich["error"],
                        "gain_over_2n": rich["errors"][1] / rich["error"] if rich["error"] else "",
                        "order_of_extrapolated": ""
                        if previous is None or not rich["error"]
                        else math.log2(previous / rich["error"]),
                    }
                )
                previous = rich["error"]
        write_csv(out / "runs.csv", rows)

        same = []
        for n in (20, 40, 80, 160):
            trapezoid = compute(http, a=0, b=5, n=n, workers=2, method="trapezoid", order="kahan", richardson=True)
            simpson = compute(http, a=0, b=5, n=2 * n, workers=2, method="simpson", order="kahan")
            same.append(
                {
                    "n": n,
                    "extrapolated_trapezoid": repr(trapezoid["richardson"]["value"]),
                    "simpson_2n": repr(simpson["value"]),
                    "difference": abs(trapezoid["richardson"]["value"] - simpson["value"]),
                }
            )
        write_csv(out / "trapezoid-is-simpson.csv", same)

        def orders(method: str) -> list[float]:
            return [
                r["order_of_extrapolated"] for r in rows if r["method"] == method and r["order_of_extrapolated"] != ""
            ][:3]

        checks = {
            "extrapolated_midpoint_is_order_4": all(abs(o - 4) < 0.2 for o in orders("midpoint")),
            "extrapolated_trapezoid_is_order_4": all(abs(o - 4) < 0.2 for o in orders("trapezoid")),
            "extrapolated_simpson_is_order_6": all(abs(o - 6) < 0.5 for o in orders("simpson")),
            "extrapolation_beats_2n_in_first_rows": all(
                r["gain_over_2n"] > 10 for r in rows if r["n"] <= 160 and r["gain_over_2n"] != ""
            ),
            "trapezoid_extrapolated_equals_simpson": all(row["difference"] < 1e-9 for row in same),
        }
        write_json(out / "summary.json", {"environment": env, "checks": checks, "passed": all(checks.values())})
        print(checks)


if __name__ == "__main__":
    main()
