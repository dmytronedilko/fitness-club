"""Д2.6: what a client gets when a resource runs out.

The row of one class is locked from outside, so requests for it cannot finish. Three situations:
one request (statement timeout), 40 requests to one instance with a pool of 10 (pool timeout), and
one request when the statement timeout is longer than the request budget (budget).
"""

import sys
import uuid
from collections import Counter
from contextlib import contextmanager

import psycopg
from common import APP_A, DB, environment, experiment, percentile, restart, send_all, wait_ready, write_csv, write_json


@contextmanager
def locked(class_id: str):
    with psycopg.connect(DB) as conn:
        conn.execute("SELECT 1 FROM gym_class WHERE id = %s FOR UPDATE", (class_id,))
        try:
            yield
        finally:
            conn.rollback()


def attack(data, class_id: str, count: int) -> list[dict]:
    requests = [
        (f"{APP_A}/v1/enrollments", user, {"Idempotency-Key": str(uuid.uuid4())}, {"class_id": class_id})
        for user in data.users(count)
    ]
    with locked(class_id):
        return send_all(requests, concurrency=count)


def describe(scenario: str, results: list[dict]) -> list[dict]:
    rows = []
    for reason, count in sorted(Counter(r["reason"] for r in results).items()):
        group = [r for r in results if r["reason"] == reason]
        rows.append(
            {
                "scenario": scenario, "answer": f"{group[0]['status']} {reason}", "count": count,
                "p50_ms": round(percentile([r["ms"] for r in group], 50)),
                "max_ms": round(max(r["ms"] for r in group)),
                "retry_after": group[0]["retry_after"],
            }
        )  # fmt: skip
    return rows


def main() -> int:
    wait_ready(APP_A)
    with experiment("resources") as (data, out):
        class_id = data.gym_class(capacity=100)
        rows = describe("statement_timeout", attack(data, class_id, 1))
        rows += describe("pool_exhaustion", attack(data, class_id, 40))
        try:
            restart(STATEMENT_TIMEOUT_MS=15000)
            rows += describe("request_budget", attack(data, class_id, 1))
        finally:
            restart()
        enrolled_by_refused = data.counters(class_id)[0]
        after = send_all(
            [(f"{APP_A}/v1/enrollments", data.users(1)[0], {"Idempotency-Key": str(uuid.uuid4())}, {"class_id": class_id})],
            concurrency=1,
        )
        for row in rows:
            print(row, flush=True)
        seen = {(r["scenario"], r["answer"]) for r in rows}
        passed = (
            {("statement_timeout", "503 database-timeout"), ("pool_exhaustion", "503 pool-exhausted"),
             ("request_budget", "503 request-timeout")} <= seen
            and all(r["answer"].startswith("503") and r["retry_after"] == "1" for r in rows)
            and enrolled_by_refused == 0 and after[0]["status"] == 201
        )  # fmt: skip
        write_csv(out / "runs.csv", rows)
        write_json(
            out / "summary.json",
            {
                "passed": passed,
                "settings": {"POOL_SIZE": 10, "POOL_TIMEOUT_S": 2, "STATEMENT_TIMEOUT_MS": 2000, "REQUEST_BUDGET_S": 5},
                "seats_taken_by_refused_requests": enrolled_by_refused,
                "request_after_the_lock_was_released": after[0]["status"],
                "environment": environment(),
            },
        )
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
