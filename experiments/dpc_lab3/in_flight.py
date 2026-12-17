"""О3.2: IN_FLIGHT_LIMIT bounds the tasks submitted to Ray and not finished.

Prediction (written before the run). The slow call lasts 300 ms for every pass, a task adds about 30–60 ms
of its own (the route to the receiver and one transaction), so one place of the limit serves about
1 / 0.35 s ≈ 3 passes per second. For the limits 2, 8 and 32 I expect about 6, 23 and 80 passes per second
until another resource (the 5 CPUs of the cluster, the pool of connections, the database) limits the
growth, so the last value is the least certain. Whatever the speed, the number of tasks in flight must
never exceed the limit, and the passes that do not fit wait in the queue of lab 1 (no 429 while it has room).
"""

import statistics

from common import FIXED_SLOW, environment, experiment, restart_ray, run_load, write_csv, write_json

LIMITS, PASSES, ROUNDS = (2, 8, 32), 160, 3

with experiment("in-flight") as (data, out):
    env = environment()
    rows, samples_rows = [], []
    for round_no in range(1, ROUNDS + 1):
        for limit in LIMITS:
            restart_ray(IN_FLIGHT_LIMIT=limit, QUEUE_CAPACITY=400, **FIXED_SLOW)
            club = data.club(capacity=PASSES)
            members = data.members(PASSES, visits=3)
            load = run_load(club, members, concurrency=50)
            data.wait_settled()
            from common import metrics

            m = metrics()
            peak_seen = max(s[1] for s in load["samples"])
            rows.append(
                {
                    "round": round_no,
                    "limit": limit,
                    "passes": PASSES,
                    "accepted": len(load["accepted"]),
                    "rejected_429": load["statuses"].get(429, 0),
                    "wall_s": round(load["wall_s"], 3),
                    "per_second": round(len(load["accepted"]) / load["wall_s"], 2),
                    "peak_in_flight_sampled": peak_seen,
                    "peak_in_flight_process": m["ray_tasks_peak"],
                    "max_queue_seen": max(s[2] for s in load["samples"]),
                }
            )
            if round_no == 1:
                samples_rows += [
                    {"limit": limit, "t_s": round(t, 3), "in_flight": a, "queue": q} for t, a, q in load["samples"]
                ]
            print(rows[-1], flush=True)
    write_csv(out / "runs.csv", rows)
    write_csv(out / "samples.csv", samples_rows)
    table = [
        {
            "limit": limit,
            "per_second_median": round(statistics.median(r["per_second"] for r in rows if r["limit"] == limit), 2),
            "peak_in_flight_max": max(r["peak_in_flight_process"] for r in rows if r["limit"] == limit),
            "rejected_429": sum(r["rejected_429"] for r in rows if r["limit"] == limit),
        }
        for limit in LIMITS
    ]
    passed = (
        all(row["peak_in_flight_max"] <= row["limit"] for row in table)
        and all(r["peak_in_flight_sampled"] <= r["limit"] for r in rows)
        and all(r["accepted"] == PASSES for r in rows)
    )
    write_json(out / "summary.json", {"environment": env, "table": table, "passed": passed})
    print(table, "passed" if passed else "FAILED")
