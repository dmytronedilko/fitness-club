"""O4.4 + D4.1: a hot key in the join, the plan, the task metrics and two remedies (salting, AQE skew join).

    uv run --project backend python experiments/dpc_lab4/skew.py

Same data (`big`: 20 000 000 visits, 30 % of them of one trainer), same cluster, same report. Variants:
  baseline   sort-merge join, AQE off, 200 shuffle partitions: the hot key lands in ONE partition
  salt       the same, the fact key is (trainer_id, salt of 16 buckets), EVERY reference row repeated per bucket
  aqe        AQE on, thresholds of the skew join lowered to 32 MiB (the data set is small)
  aqe-split  the same + requireAllClusterKeysForDistribution: the aggregation no longer reuses the partitioning
             of the join, so splitting the hot partition does not add a shuffle and AQE may apply the skew join
  broadcast  the default plan of Spark (the reference is 200 rows): no shuffle of the facts at all
Every variant runs 5 times, interleaved. For each run: the stage that reads the most records (the join), its
tasks, max and median duration and records, the duration of the job and the equality with the reference.
"""

import statistics

import common as c

AQE_CONF = [
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes=33554432",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes=33554432",
]
VARIANTS = {
    "baseline": {"join": "shuffle", "aqe": "off"},
    "salt": {"join": "shuffle", "aqe": "off", "skew": "salt", "salt_buckets": 16},
    "aqe": {"join": "shuffle", "aqe": "on", "conf": AQE_CONF},
    "aqe-split": {
        "join": "shuffle",
        "aqe": "on",
        "conf": [*AQE_CONF, "spark.sql.requireAllClusterKeysForDistribution=true"],
    },
    "broadcast": {"join": "auto", "aqe": "off"},
}
REPEATS = 5


def med(rows: list[dict], key: str) -> float | None:
    values = [r[key] for r in rows if r[key] is not None]
    return statistics.median(values) if values else None


def main() -> int:
    runs, stages = [], []
    with c.experiment("skew") as (http, out, env):
        c.dataset("big", 20_000_000)
        reference = http.get("/v1/reports/main/reference", params={"dataset": "big"}).json()["rows"]
        for repeat in range(1, REPEATS + 1):
            for name, params in VARIANTS.items():
                run = c.refresh(http, dataset="big", **params)
                stats = c.run_stats(run)
                table = c.stage_table(stats["app_id"])
                join = c.join_stage(table) or {
                    "stage": None, "tasks": None, "max_ms": None, "median_ms": None, "ratio_ms": None,
                    "shuffle_max_records": None, "shuffle_median_records": None,
                }  # fmt: skip
                runs.append({
                    "variant": name, "repeat": repeat, "job_s": stats["job_s"], "wall_s": stats["wall_s"],
                    "equal": c.compare(run["body"]["rows"], reference)["equal"], "join_stage": join["stage"],
                    "join_tasks": join["tasks"], "join_max_ms": join["max_ms"], "join_median_ms": join["median_ms"],
                    "join_ratio_ms": join["ratio_ms"], "join_max_records": join["shuffle_max_records"],
                    "join_median_records": join["shuffle_median_records"],
                    "join_ratio_records": round(join["shuffle_max_records"] / join["shuffle_median_records"], 2)
                    if join["shuffle_median_records"] else None,
                    "app_id": stats["app_id"],
                })  # fmt: skip
                stages += [{"variant": name, "repeat": repeat, **row} for row in table]
                print(runs[-1], flush=True)
                if repeat == 1:  # the plan as it was executed (for AQE: the final one after the runtime changes)
                    (out / f"plan-{name}.txt").write_text(c.final_plan(stats["app_id"]), encoding="utf-8")
        c.write_csv(out / "runs.csv", runs)
        c.write_csv(out / "stages.csv", stages)
        summary = {}
        for name in VARIANTS:
            mine = [r for r in runs if r["variant"] == name]
            summary[name] = {
                "job_s_median": round(statistics.median(r["job_s"] for r in mine), 2),
                "job_s_min": min(r["job_s"] for r in mine), "job_s_max": max(r["job_s"] for r in mine),
                "join_max_ms_median": med(mine, "join_max_ms"), "join_median_ms_median": med(mine, "join_median_ms"),
                "join_ratio_records_median": med(mine, "join_ratio_records"),
                "join_max_records_median": med(mine, "join_max_records"),
                "join_tasks": mine[0]["join_tasks"], "all_equal": all(r["equal"] for r in mine),
            }  # fmt: skip
        c.write_json(out / "summary.json", {
            "experiment": "dpc-lab4/skew", "environment": env, "repeats": REPEATS, "variants": VARIANTS,
            "medians": summary, "passed": all(v["all_equal"] for v in summary.values()),
        })  # fmt: skip
        for name, row in summary.items():
            print(name, row)
        return 0 if all(v["all_equal"] for v in summary.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
