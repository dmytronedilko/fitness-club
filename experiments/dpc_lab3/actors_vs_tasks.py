"""Д3.1: the same scenario with Ray tasks and with Ray actors.

Scenario: 160 passes, the slow call of 300 ms, IN_FLIGHT_LIMIT=8, the same receiver, 3 rounds taken in
turns. Actors: 8 long-lived processes, a pass is a call of the actor with the fewest calls in flight.

Prediction (written before the run). Both ways keep 8 passes in flight, so steady throughput should be the
same within the noise (I expect the difference below 10 %). The start differs: a task needs a free worker
process of Ray, an actor is a process that has to be created first, so the first pass after a restart
should be slower with actors by the time of creating them (roughly a second); after that actors may be a
little faster because the process and the connection to the receiver are already there.
"""

import statistics
import time

import httpx
from common import (
    API,
    AUTH,
    FIXED_SLOW,
    Data,
    body,
    environment,
    experiment,
    metrics,
    percentile,
    restart,
    run_load,
    totals,
    write_csv,
    write_json,
)

PASSES, ROUNDS = 160, 3


def cold_pass(data: Data) -> float:
    """Seconds from sending the first pass after a restart to its final state (the connection and actors included)."""
    club, (member,) = data.club(5), data.members(1, 3)
    with httpx.Client(base_url=API, headers=AUTH, timeout=120) as http:
        began = time.monotonic()
        response = http.post("/v1/entries", json=body(club, member))
        while http.get(response.headers["location"]).json()["state"] not in {"done", "rejected", "failed"}:
            time.sleep(0.02)
        return time.monotonic() - began


with experiment("actors-vs-tasks") as (data, out):
    env = environment()
    rows, cold = [], []
    for round_no in range(1, ROUNDS + 1):
        for mode in ("tasks", "actors"):
            restart(EXECUTION="ray", RAY_MODE=mode, RAY_ACTORS=8, IN_FLIGHT_LIMIT=8, QUEUE_CAPACITY=400, **FIXED_SLOW)
            cold.append({"round": round_no, "mode": mode, "first_pass_s": round(cold_pass(data), 3)})
            club = data.club(capacity=PASSES)
            load = run_load(club, data.members(PASSES, visits=3), concurrency=50)
            data.wait_settled()
            totals_ms = totals(load["accepted"])
            rows.append(
                {
                    "round": round_no,
                    "mode": mode,
                    "accepted": len(load["accepted"]),
                    "wall_s": round(load["wall_s"], 3),
                    "per_second": round(len(load["accepted"]) / load["wall_s"], 2),
                    "p95_total_ms": round(percentile(totals_ms, 95), 1),
                    "median_total_ms": round(percentile(totals_ms, 50), 1),
                    "peak_in_flight": metrics()["ray_tasks_peak"],
                }
            )
            print(rows[-1], cold[-1], flush=True)
    write_csv(out / "runs.csv", rows)
    write_csv(out / "cold.csv", cold)
    table = [
        {
            "mode": mode,
            "per_second_median": round(statistics.median(r["per_second"] for r in rows if r["mode"] == mode), 2),
            "p95_total_ms_median": round(statistics.median(r["p95_total_ms"] for r in rows if r["mode"] == mode), 1),
            "first_pass_s_median": round(statistics.median(c["first_pass_s"] for c in cold if c["mode"] == mode), 3),
        }
        for mode in ("tasks", "actors")
    ]
    passed = all(r["accepted"] == PASSES and r["peak_in_flight"] <= 8 for r in rows)
    write_json(out / "summary.json", {"environment": env, "table": table, "passed": passed})
    print(table, "passed" if passed else "FAILED")
