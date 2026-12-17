"""О2.1: simultaneous enrollments for the last seats through app-a and app-b.

Five runs of each shape: 20 requests for 1 seat (the race of the C06 card) and 200 requests for 10 seats.
"""

import sys
import uuid
from collections import Counter

from common import APP_A, APP_B, environment, experiment, send_all, wait_ready, write_csv, write_json

SHAPES = [(1, 20), (10, 200)]
RUNS = 5


def main() -> int:
    wait_ready(APP_A, APP_B)
    rows = []
    with experiment("invariant") as (data, out):
        for capacity, count in SHAPES:
            for run in range(1, RUNS + 1):
                class_id = data.gym_class(capacity)
                requests = [
                    (f"{(APP_A, APP_B)[i % 2]}/v1/enrollments", user, {"Idempotency-Key": str(uuid.uuid4())},
                     {"class_id": class_id})
                    for i, user in enumerate(data.users(count))
                ]  # fmt: skip
                results = send_all(requests, concurrency=min(count, 40))
                codes = Counter(r["status"] for r in results)
                enrolled, offered, enrolled_rows = data.counters(class_id)
                rows.append(
                    {
                        "capacity": capacity, "requests": count, "run": run,
                        "via_app_a": sum(r["url"].startswith(APP_A) for r in results),
                        "via_app_b": sum(r["url"].startswith(APP_B) for r in results),
                        "created_201": codes[201], "refused_409": codes[409],
                        "other": count - codes[201] - codes[409],
                        "enrolled_counter": enrolled, "enrolled_rows": enrolled_rows,
                    }
                )  # fmt: skip
                print(rows[-1], flush=True)
        passed = all(
            r["created_201"] == r["enrolled_counter"] == r["enrolled_rows"] == r["capacity"] and r["other"] == 0
            for r in rows
        )
        write_csv(out / "runs.csv", rows)
        write_json(out / "summary.json", {"passed": passed, "runs": len(rows), "environment": environment()})
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
