"""Shared loop of the D4.2 and D4.4 experiments: variants of one report, interleaved repeats, metrics, summary."""

import statistics
from typing import Any

import common as c


def longest(rows: list[dict[str, Any]]) -> list[int]:
    return [r["join_max_ms"] for r in rows if r["join_max_ms"] is not None]


def run_variants(
    name: str,
    title: str,
    variants: dict[str, dict[str, Any]],
    *,
    repeats: int,
    dataset: str = "big",
    rows: int = 20_000_000,
) -> int:
    runs: list[dict[str, Any]] = []
    stages: list[dict[str, Any]] = []
    with c.experiment(name) as (http, out, env):
        c.dataset(dataset, rows)
        reference = http.get("/v1/reports/main/reference", params={"dataset": dataset}).json()["rows"]
        for repeat in range(1, repeats + 1):
            for variant, params in variants.items():
                run = c.refresh(http, dataset=dataset, **params)
                stats = c.run_stats(run)
                table = c.stage_table(stats["app_id"])
                plan = c.final_plan(stats["app_id"])
                final = plan.split("== Initial Plan ==")[0]
                join = c.join_stage(table)
                runs.append({
                    "variant": variant, "repeat": repeat, "job_s": stats["job_s"], "wall_s": stats["wall_s"],
                    "equal": c.compare(run["body"]["rows"], reference)["equal"],
                    "exchanges": sum(" Exchange (" in line and "Broadcast" not in line for line in final.splitlines()),
                    "broadcast_exchanges": final.count("BroadcastExchange ("),
                    "join": "BroadcastHashJoin" if "BroadcastHashJoin" in final else "SortMergeJoin",
                    "stages": len(table), "tasks": sum(r["tasks"] for r in table),
                    "shuffle_read_mb": round(sum(r["shuffle_read_mb"] for r in table), 1),
                    "join_tasks": join["tasks"] if join else None,
                    "join_max_ms": join["max_ms"] if join else None,
                    "join_median_ms": join["median_ms"] if join else None,
                    "join_max_records": join["shuffle_max_records"] if join else None,
                    "app_id": stats["app_id"],
                })  # fmt: skip
                stages += [{"variant": variant, "repeat": repeat, **row} for row in table]
                print(runs[-1], flush=True)
                if repeat == 1:
                    (out / f"plan-{variant}.txt").write_text(plan, encoding="utf-8")
        c.write_csv(out / "runs.csv", runs)
        c.write_csv(out / "stages.csv", stages)
        medians = {}
        for variant in variants:
            mine = [r for r in runs if r["variant"] == variant]
            medians[variant] = {
                "job_s_median": round(statistics.median(r["job_s"] for r in mine), 2),
                "job_s_min": min(r["job_s"] for r in mine), "job_s_max": max(r["job_s"] for r in mine),
                "exchanges": mine[0]["exchanges"], "join": mine[0]["join"], "tasks": mine[0]["tasks"],
                "shuffle_read_mb": mine[0]["shuffle_read_mb"], "join_tasks": mine[0]["join_tasks"],
                "join_max_ms_median": statistics.median(longest(mine) or [0]),
                "all_equal": all(r["equal"] for r in mine),
            }  # fmt: skip
        passed = all(v["all_equal"] for v in medians.values())
        c.write_json(out / "summary.json", {
            "experiment": f"dpc-lab4/{name}", "title": title, "environment": env, "repeats": repeats,
            "variants": variants, "medians": medians, "passed": passed,
        })  # fmt: skip
        for variant, row in medians.items():
            print(variant, row)
        return 0 if passed else 1
