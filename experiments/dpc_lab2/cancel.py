"""Д2.6: cancelling an asynchronous computation.

A computation of 300 000 000 parts in 4 processes (about 30 s if left alone) is cancelled after 0,
0.1, 0.5 and 2 seconds, five times each. The time is counted from sending DELETE until GET shows no
active parts; GET is asked every 5 ms. The result must be absent, and the slot of the computation free.
"""

import time

from common import client, compute, experiment, median, write_csv, write_json

BODY = {"a": 0, "b": 16, "n": 300_000_000, "workers": 4, "async": True}
DELAYS_S = (0.0, 0.1, 0.5, 2.0)
REPEATS = 5


def main() -> None:
    with experiment("cancel") as (out, env), client() as http:
        compute(http, a=0, b=16, n=1000, workers=4)
        rows = []
        for delay in DELAYS_S:
            for repeat in range(1, REPEATS + 1):
                job = http.post("/v1/compute", json=BODY)
                assert job.status_code == 202, job.text
                job_id = job.json()["id"]
                time.sleep(delay)
                seen = http.get(f"/v1/compute/{job_id}").json()["active_parts"]
                sent = time.monotonic()
                assert http.delete(f"/v1/compute/{job_id}").status_code == 202
                zero_at = cancelled_at = None
                while time.monotonic() - sent < 10:
                    state = http.get(f"/v1/compute/{job_id}").json()
                    now = time.monotonic() - sent
                    if zero_at is None and state["active_parts"] == 0:
                        zero_at = now
                    if state["state"] == "cancelled":
                        cancelled_at = now
                        break
                    time.sleep(0.005)
                rows.append(
                    {
                        "cancel_after_s": delay,
                        "repeat": repeat,
                        "active_parts_before": seen,
                        "no_active_parts_after_s": zero_at,
                        "state_cancelled_after_s": cancelled_at,
                        "result": state["result"],
                        "state": state["state"],
                    }
                )
                print(rows[-1], flush=True)
        slot_free = compute(http, a=0, b=16, n=1_000_000, workers=4)["within_tolerance"]
        write_csv(out / "runs.csv", rows)

        zero = [r["no_active_parts_after_s"] for r in rows]
        summary = {
            "environment": env,
            "n": BODY["n"],
            "runs": len(rows),
            "no_active_parts_median_s": median(zero),
            "no_active_parts_max_s": max(zero),
            "state_cancelled_max_s": max(r["state_cancelled_after_s"] for r in rows),
            "slot_free_after": slot_free,
        }
        summary["passed"] = bool(
            max(zero) <= 1.0 and all(r["result"] is None and r["state"] == "cancelled" for r in rows) and slot_free
        )
        write_json(out / "summary.json", summary)
        print(summary)


if __name__ == "__main__":
    main()
