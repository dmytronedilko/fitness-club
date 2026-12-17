"""Д2.2: a row lock against a conditional UPDATE under the same load, plus the unprotected mode.

Enrollments by different users, 40 at a time, split between app-a and app-b:
  scarce    - 600 requests for 50 seats: a rush that is over in about a second;
  plenty    - 600 requests for 600 seats: every request takes a seat;
  sustained - 6000 requests for 50 seats: the same rush, followed by a long run of refusals.
The unprotected mode runs only `scarce`, on classes created with guarded = false.
Modes are interleaved and each is repeated five times, with fresh instances every time. The pools are
opened at full size (POOL_MIN = 10): a pool that is still growing would add the time of new
connections to whichever measurement happens to come first.
"""

import statistics
import sys
import time
import uuid
from collections import Counter

from common import APP_A, APP_B, environment, experiment, percentile, restart, send_all, write_csv, write_json

CONCURRENCY, RUNS = 40, 5
SHAPES = {"scarce": (50, 600), "plenty": (600, 600), "sustained": (50, 6000)}  # seats, requests
ALL = list(SHAPES)
PLAN = [("protected", ALL), ("conditional", ALL), ("unprotected", ["scarce"])]


def load(data, class_id: str, count: int) -> tuple[float, list[dict]]:
    requests = [
        (f"{(APP_A, APP_B)[i % 2]}/v1/enrollments", user, {"Idempotency-Key": str(uuid.uuid4())}, {"class_id": class_id})
        for i, user in enumerate(data.users(count))
    ]
    started = time.perf_counter()
    results = send_all(requests, concurrency=CONCURRENCY)
    return time.perf_counter() - started, results


def main() -> int:
    rows = []
    with experiment("compare") as (data, out):
        try:
            for run in range(1, RUNS + 1):
                for mode, shapes in PLAN:
                    restart(INVARIANT_MODE=mode, POOL_MIN=10)
                    time.sleep(3)  # /ready needs one connection; the other nine open in the background
                    load(data, data.gym_class(1000), 200)  # warm up pools and code paths, not measured
                    for shape in shapes:
                        capacity, count = SHAPES[shape]
                        class_id = data.gym_class(capacity, guarded=mode != "unprotected")
                        seconds, results = load(data, class_id, count)
                        codes = Counter(r["status"] for r in results)
                        times = [r["ms"] for r in results]
                        enrolled, _, _ = data.counters(class_id)
                        rows.append(
                            {
                                "run": run, "mode": mode, "shape": shape, "capacity": capacity,
                                "requests": count, "seconds": round(seconds, 2),
                                "requests_per_s": round(count / seconds, 1),
                                "p50_ms": round(percentile(times, 50), 1), "p95_ms": round(percentile(times, 95), 1),
                                "created_201": codes[201], "refused_409": codes[409],
                                "unavailable_503": codes[503],
                                "other": count - codes[201] - codes[409] - codes[503],
                                "enrolled": enrolled, "over_capacity": max(enrolled - capacity, 0),
                            }
                        )  # fmt: skip
                        print(rows[-1], flush=True)
        finally:
            restart()
        medians = {}
        for mode, shapes in PLAN:
            for shape in shapes:
                group = [r for r in rows if (r["mode"], r["shape"]) == (mode, shape)]
                medians[f"{mode}/{shape}"] = {
                    key: statistics.median(r[key] for r in group)
                    for key in ("requests_per_s", "p50_ms", "p95_ms", "enrolled", "unavailable_503")
                } | {"runs_over_capacity": sum(r["over_capacity"] > 0 for r in group)}
        protected = [r for r in rows if r["mode"] != "unprotected"]
        passed = all(r["over_capacity"] == 0 and r["other"] == 0 for r in protected)
        write_csv(out / "runs.csv", rows)
        write_json(out / "summary.json", {"passed": passed, "medians": medians, "environment": environment()})
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
