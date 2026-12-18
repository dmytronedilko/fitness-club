"""O4.2 + O4.3: the batch report through the API, compared with the reference by keys.

    uv run --project backend python experiments/dpc_lab4/report.py

For the data sets `small` (120 000 rows) and `big` (20 000 000 rows): POST /v1/reports/main/refresh, wait for
the job, read GET /v1/reports/main and GET /v1/reports/main/reference (DuckDB, no Spark) and compare group by
group: counters and sums exactly, the average within 1e-9. Also: the comparison does not depend on the row
order, and the average of the per-hour averages of a trainer differs from the average computed from the total
sum and the total count (the typical mistake of the guide).
"""

import random

import common as c


def mean_of_means_gap(rows: list[dict]) -> float:
    """Largest gap, over trainers, between the mean of the hourly averages and total_minutes / visits."""
    by_trainer: dict[str, list[dict]] = {}
    for row in rows:
        by_trainer.setdefault(row["trainer_id"], []).append(row)
    gaps = []
    for group in by_trainer.values():
        exact = sum(r["total_minutes"] for r in group) / sum(r["visits"] for r in group)
        naive = sum(r["avg_minutes"] for r in group) / len(group)
        gaps.append(abs(exact - naive))
    return max(gaps)


def main() -> int:
    results = []
    with c.experiment("report") as (http, out, env):
        for name, rows in (("small", 120_000), ("big", 20_000_000)):
            c.dataset(name, rows)
            run = c.refresh(http, dataset=name)
            stats = c.run_stats(run)
            reference = http.get("/v1/reports/main/reference", params={"dataset": name}).json()
            report_rows = run["body"]["rows"]
            shuffled = list(report_rows)
            random.Random(1).shuffle(shuffled)
            result = {
                "dataset": name, "history_rows": rows, **stats, "state": run["state"],
                "reference_engine": reference["engine"], **c.compare(report_rows, reference["rows"]),
                "equal_after_shuffle": c.compare(shuffled, reference["rows"])["equal"],
                "mean_of_means_gap_minutes": round(mean_of_means_gap(report_rows), 4),
                "total_visits_equals_history_rows": sum(r["visits"] for r in report_rows) == rows,
            }  # fmt: skip
            results.append(result)
            print(result)
        c.write_csv(out / "comparison.csv", results)
        passed = all(
            r["state"] == "done" and r["equal"] and r["equal_after_shuffle"] and r["total_visits_equals_history_rows"]
            for r in results
        )
        c.write_json(out / "summary.json", {
            "experiment": "dpc-lab4/report", "environment": env, "tolerance": c.TOLERANCE,
            "keys": list(c.KEYS), "results": results, "passed": passed,
        })  # fmt: skip
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
