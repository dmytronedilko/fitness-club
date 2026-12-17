"""О4.5: how a client should wait for a long operation.

The client starts a charge (202 with `Retry-After`) and then asks for the state. Two clients are compared on the
same series of operations: one waits as long as the last answer says in `Retry-After`, the other asks every 100 ms.
Counted: requests per operation and how long after the operation became final the client learned it (both
moments are read from the clock of the database: `operations.updated_at` and `now()` of the query that saw the end).
"""

import statistics
import time

import httpx
from common import WEB, auth, charge, enroll, experiment, restart_sim, write_csv, write_json

OPERATIONS = 8


def watch(data, user: str, operation: str, first_wait: float, honor: bool) -> dict:
    requests, wait = 0, first_wait
    while True:
        time.sleep(wait)
        response = httpx.get(f"{WEB}/v1/operations/{operation}", headers=auth(user), timeout=10)
        requests += 1
        body = response.json()
        if body["state"] in {"succeeded", "failed"}:
            row = data.db.execute("SELECT now() - updated_at FROM operations WHERE id = %s", (operation,)).fetchone()
            return {"requests": requests, "learned_after_s": round(row[0].total_seconds(), 3)}
        wait = float(response.headers["retry-after"]) if honor else 0.1


def main() -> None:
    with experiment("polling") as (data, out, env):
        rows = []
        try:
            restart_sim(SIM_REJECT_SHARE=0)
            for number in range(OPERATIONS):
                for mode, honor in (("Retry-After", True), ("every 100 ms", False)):
                    (user,) = data.users(1)
                    _, enrollment = enroll(data, user)
                    time.sleep(1)
                    started = charge(user, enrollment)
                    seen = watch(
                        data, user, started.json()["id"], float(started.headers["retry-after"]) if honor else 0.1, honor
                    )
                    rows.append({"client": mode, "operation": number + 1, **seen})
                    print(rows[-1], flush=True)
        finally:
            restart_sim()
        write_csv(out / "polls.csv", rows)
        summary = {
            "environment": env,
            "operations_per_client": OPERATIONS,
            "retry_after_s": float(started.headers["retry-after"]),
        }
        for mode in ("Retry-After", "every 100 ms"):
            mine = [r for r in rows if r["client"] == mode]
            summary[mode] = {
                "requests_per_operation_mean": round(statistics.mean(r["requests"] for r in mine), 1),
                "requests_per_operation_max": max(r["requests"] for r in mine),
                "learned_after_s_mean": round(statistics.mean(r["learned_after_s"] for r in mine), 3),
                "learned_after_s_max": max(r["learned_after_s"] for r in mine),
            }
        summary["passed"] = (
            summary["Retry-After"]["requests_per_operation_mean"]
            < summary["every 100 ms"]["requests_per_operation_mean"]
            and summary["Retry-After"]["learned_after_s_max"] <= summary["retry_after_s"] + 0.5
        )
        write_json(out / "summary.json", summary)


if __name__ == "__main__":
    main()
