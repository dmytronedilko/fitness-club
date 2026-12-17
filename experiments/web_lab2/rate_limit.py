"""Д2.1: one user sends 200 changing requests, alternating between app-a and app-b.

The limit is 120 a minute. A limit kept in the memory of each instance would let 200 through;
a shared one lets exactly 120 through.
"""

import sys
import uuid
from collections import Counter

from common import APP_A, APP_B, environment, experiment, send_all, wait_ready, write_csv, write_json

LIMIT, REQUESTS = 120, 200


def main() -> int:
    wait_ready(APP_A, APP_B)
    with experiment("rate-limit") as (data, out):
        [user] = data.users(1)
        class_id = data.gym_class(5)
        data.db.execute(
            """INSERT INTO enrollment (id, user_id, class_id, status, payment, price_kopecks, currency)
               VALUES (%s, %s, %s, 'cancelled', 'membership', 0, 'UAH')""",
            (f"{data.tag}-e", user, class_id),
        )
        # cancelling a cancelled enrollment changes nothing and answers 200: a clean probe of the limit
        requests = [
            (f"{(APP_A, APP_B)[i % 2]}/v1/enrollments/{data.tag}-e/cancel", user, {}, None) for i in range(REQUESTS)
        ]
        results = send_all(requests, concurrency=8)
        rows = []
        for name, base in (("app-a", APP_A), ("app-b", APP_B)):
            mine = [r for r in results if r["url"].startswith(base)]
            codes = Counter(r["status"] for r in mine)
            rows.append({"instance": name, "requests": len(mine), "allowed_200": codes[200], "refused_429": codes[429]})
        waits = [int(r["retry_after"]) for r in results if r["status"] == 429]
        other = send_all(
            [(f"{APP_A}/v1/enrollments", data.users(1)[0], {"Idempotency-Key": str(uuid.uuid4())}, {"class_id": class_id})],
            concurrency=1,
        )
        summary = {
            "limit_per_minute": LIMIT,
            "requests": REQUESTS,
            "allowed": sum(r["allowed_200"] for r in rows),
            "refused": sum(r["refused_429"] for r in rows),
            "retry_after_s": {"min": min(waits, default=None), "max": max(waits, default=None)},
            "another_user_at_the_same_time": other[0]["status"],
            "environment": environment(),
        }
        summary["passed"] = summary["allowed"] == LIMIT and summary["refused"] == REQUESTS - LIMIT and other[0]["status"] == 201
        print(rows, summary, flush=True)
        write_csv(out / "runs.csv", rows)
        write_json(out / "summary.json", summary)
    return 0 if summary["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
