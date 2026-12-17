"""Д2.4: sequential, pairwise and Kahan summation, n and 2n.

One process, the whole day: the method gives no error there, so what remains is rounding. For a few
terms of very different size (a made-up case) the difference between the orders is shown in the open.
"""

import math

from common import client, compute, experiment, write_csv, write_json

ORDERS = ("naive", "pairwise", "kahan")


def hard_terms() -> list[float]:
    return [1e8] + [1e-8] * 1_000_000


def main() -> None:
    from fitclub.compute import integral

    with experiment("summation") as (out, env), client() as http:
        rows = []
        for base in (1_000_000, 10_000_000):
            for n in (base, 2 * base):
                for order in ORDERS:
                    r = compute(http, a=0, b=16, n=n, workers=1, order=order)
                    rows.append(
                        {
                            "n": n,
                            "order": order,
                            "relative_error": r["error"],
                            "abs_error": r["abs_error"],
                            "rounding_bound": r["rounding_error_bound"],
                            "wall_s": r["wall_s"],
                        }
                    )
                    print(rows[-1], flush=True)
        write_csv(out / "integral.csv", rows)

        exact = math.fsum(hard_terms())
        made_up = [
            {
                "order": order,
                "sum": repr(integral.FOLDS[order](hard_terms())),
                "abs_error": abs(integral.FOLDS[order](hard_terms()) - exact),
                "relative_error": abs(integral.FOLDS[order](hard_terms()) - exact) / exact,
            }
            for order in ORDERS
        ]
        write_csv(out / "made-up-terms.csv", made_up)
        print(made_up)

        checks = {
            "all_within_the_rounding_bound": all(r["relative_error"] <= r["rounding_bound"] for r in rows),
            "kahan_and_pairwise_beat_naive_on_the_made_up_terms": all(
                made_up[i]["abs_error"] < made_up[0]["abs_error"] / 100 for i in (1, 2)
            ),
            "naive_has_the_largest_total_error": sum(r["abs_error"] for r in rows if r["order"] == "naive")
            > max(sum(r["abs_error"] for r in rows if r["order"] == o) for o in ("pairwise", "kahan")),
        }
        write_json(out / "summary.json", {"environment": env, "checks": checks, "passed": all(checks.values())})
        print(checks)


if __name__ == "__main__":
    main()
