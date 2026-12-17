"""Д2.3 and Д2.5: ten people cancel at once, every cancellation is sent twice, to both instances.

A class of 10 seats with 30 people waiting. After the cancellations exactly 10 offers must exist,
and they must belong to the first 10 people of the queue.
"""

import sys
import uuid
from collections import Counter

from common import APP_A, APP_B, environment, experiment, send_all, wait_ready, write_csv, write_json

SEATS, WAITING, RUNS = 10, 30, 5


def main() -> int:
    wait_ready(APP_A, APP_B)
    rows = []
    with experiment("offers") as (data, out):
        for run in range(1, RUNS + 1):
            class_id = data.gym_class(SEATS)
            users = data.users(SEATS + WAITING)
            join = [
                (f"{APP_A}/v1/enrollments", user, {"Idempotency-Key": str(uuid.uuid4())},
                 {"class_id": class_id, "on_full": "waitlist"})
                for user in users
            ]  # fmt: skip
            joined = send_all(join, concurrency=1)  # one by one: the order of the queue is known
            assert {r["status"] for r in joined} == {201}, Counter(r["status"] for r in joined)
            ids = dict(data.db.execute("SELECT user_id, id FROM enrollment WHERE class_id = %s", (class_id,)).fetchall())
            cancels = [
                (f"{base}/v1/enrollments/{ids[user]}/cancel", user, {}, None)
                for user in users[:SEATS]
                for base in (APP_A, APP_B)
            ]
            results = send_all(cancels, concurrency=len(cancels))
            offered = {
                user for (user,) in data.db.execute(
                    "SELECT user_id FROM enrollment WHERE class_id = %s AND status = 'offered'", (class_id,)
                ).fetchall()
            }  # fmt: skip
            enrolled_counter, offered_counter, _ = data.counters(class_id)
            rows.append(
                {
                    "run": run, "seats": SEATS, "waiting": WAITING,
                    "cancel_requests": len(cancels),
                    "answered_200": sum(r["status"] == 200 for r in results),
                    "offers": len(offered), "offered_counter": offered_counter, "enrolled_counter": enrolled_counter,
                    "offered_to_the_first_in_queue": offered == set(users[SEATS : 2 * SEATS]),
                }
            )  # fmt: skip
            print(rows[-1], flush=True)
        passed = all(
            r["answered_200"] == r["cancel_requests"] and r["offers"] == r["offered_counter"] == SEATS
            and r["enrolled_counter"] == 0 and r["offered_to_the_first_in_queue"]
            for r in rows
        )  # fmt: skip
        write_csv(out / "runs.csv", rows)
        write_json(out / "summary.json", {"passed": passed, "environment": environment()})
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
