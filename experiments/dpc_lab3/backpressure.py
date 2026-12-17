"""Д3.4: a slow receiver of effects and backpressure.

Two delays of the receiver, 0 and 300 ms, everything else equal: IN_FLIGHT_LIMIT=8, the queue of 40
places, the slow call of 300 ms, passes offered at a fixed rate of 18 per second for 30 s (540 passes)
whatever the answers are, 3 rounds in turns. Senders do not retry.

History of the design (all numbers are kept in results/dpc-lab3/backpressure/):
1. 300 passes at once through 60 senders (`burst-runs.csv`): the queue and the limit were full within the
   first second for both delays, so the share of 429 was the same, 84 %, and told nothing about the delay.
2. 13 passes per second (`paced13-runs.csv`): no 429 in any of 6 runs. The capacity with a slow receiver
   proved to be above 13 per second, so that rate was below the knee for both delays.
3. The final run below uses 18 per second.

Prediction for 3 (written after 1 and 2, before the run). Without the delay a task lasts about 0.33 s, so the
limit 8 serves about 24 passes per second and 18 per second is below capacity: almost no 429, a short queue,
p95 of the full execution below one second. With the delay a task lasts about 0.63 s, the capacity is about
8 / 0.63 = 12.7 per second and the offer is 1.4 times larger: the queue of 40 places fills up in about
40 / (18 - 12.7) = 8 s, after that about (18 - 12.7) / 18 = 29 % of the offers must get 429, the throughput
must stay near 12.7, and the p95 of the accepted passes must rise to the time of a full queue, about
40 / 12.7 + 0.63 = 3.8 s. The queue and the limit pass the delay back to the senders as 429 instead of
letting tasks pile up in Ray.
"""

import statistics

from common import (
    FIXED_SLOW,
    environment,
    experiment,
    metrics,
    percentile,
    restart_ray,
    run_paced,
    totals,
    write_csv,
    write_json,
)

DELAYS, RATE, SECONDS, ROUNDS = (0, 300), 18, 30, 3
PASSES = RATE * SECONDS

with experiment("backpressure") as (data, out):
    env = environment()
    rows = []
    for round_no in range(1, ROUNDS + 1):
        for delay in DELAYS:
            restart_ray(RECEIVER_DELAY_MS=delay, IN_FLIGHT_LIMIT=8, QUEUE_CAPACITY=40, **FIXED_SLOW)
            club = data.club(capacity=PASSES)
            load = run_paced(club, data.members(PASSES, visits=3), RATE)
            data.wait_settled()
            totals_ms = totals(load["accepted"])
            rows.append(
                {
                    "round": round_no,
                    "receiver_delay_ms": delay,
                    "offered": PASSES,
                    "rate_per_s": RATE,
                    "accepted": len(load["accepted"]),
                    "rejected_429": load["statuses"].get(429, 0),
                    "share_429": round(load["statuses"].get(429, 0) / PASSES, 3),
                    "wall_s": round(load["wall_s"], 3),
                    "per_second": round(len(load["accepted"]) / load["wall_s"], 2),
                    "p95_total_ms": round(percentile(totals_ms, 95), 1),
                    "median_total_ms": round(percentile(totals_ms, 50), 1),
                    "peak_in_flight": metrics()["ray_tasks_peak"],
                }
            )
            print(rows[-1], flush=True)
    write_csv(out / "runs.csv", rows)
    table = [
        {
            "receiver_delay_ms": d,
            "per_second_median": round(
                statistics.median(r["per_second"] for r in rows if r["receiver_delay_ms"] == d), 2
            ),
            "p95_total_ms_median": round(
                statistics.median(r["p95_total_ms"] for r in rows if r["receiver_delay_ms"] == d), 1
            ),
            "share_429_median": round(
                statistics.median(r["share_429"] for r in rows if r["receiver_delay_ms"] == d), 3
            ),
        }
        for d in DELAYS
    ]
    passed = all(r["peak_in_flight"] <= 8 for r in rows) and all(
        r["accepted"] + r["rejected_429"] == PASSES for r in rows
    )
    write_json(out / "summary.json", {"environment": env, "table": table, "passed": passed})
    print(table, "passed" if passed else "FAILED")
