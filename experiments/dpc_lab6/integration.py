"""The contract `seat.released` / `seat.assigned` between the parts: delay, duplicates, reordering, late messages and
the unavailability of the other part.

    uv run --project backend python experiments/dpc_lab6/integration.py

Scene of every case: a class of one seat, the holder and people in the queue. `latency`: the time from the answer of
`POST .../cancel` to the offer in the database (10 runs). The cases (matrix.csv) state what was done, what must happen
and what happened:
  duplicate-release     the event `seat.released` is published a second time (same id): one assignment;
  duplicate-assignment  the event `seat.assigned` is delivered a second time (same assignment_id): one offer;
  assignment-first      `seat.assigned` comes BEFORE the seat is freed (reordering): skipped, the person keeps waiting;
  late-assignment       `seat.assigned` for a person who has left the queue: skipped;
  allocator-down        both coordinators are stopped for 10 s: Web cancels at once, the queue waits, then moves;
  web-down              the worker of the Web part is stopped for 10 s: the assignment waits in Kafka, then is applied.
"""

import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "backend"))
import common as c  # noqa: E402
import httpx  # noqa: E402

from fitclub.platform import outbox  # noqa: E402

LATENCY_RUNS = 10
DOWN_S = 10


def wait_status(scene: c.Scene, number: int, status: str, seconds: float = 40) -> float:
    began = time.monotonic()
    c.wait_for(lambda: scene.status(number) == status, seconds, f"status {status}", every=0.05)
    return time.monotonic() - began


def send_assignment(stand: c.Stand, scene: c.Scene, number: int, assignment_id: str | None = None) -> str:
    assignment_id = assignment_id or str(uuid.uuid4())
    data = {
        "schema_version": 1, "assignment_id": assignment_id, "release_id": str(uuid.uuid4()),
        "class_id": scene.class_id, "enrollment_id": scene.queue[number][1], "generation": 1, "lamport": 1,
    }  # fmt: skip
    body = outbox.envelope("seat.assigned", assignment_id, 1, data)
    stand.db.execute(
        """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
           VALUES (%s, 'seat-events', %s, 'seat.assigned', %s, 1, %s)""",
        (body["id"], scene.class_id, scene.queue[number][1], json.dumps(body)),
    )
    return assignment_id


def applied(stand: c.Stand, assignment_id: str) -> str | None:
    row = stand.db.execute(
        "SELECT outcome FROM applied_assignment WHERE assignment_id = %s", (assignment_id,)
    ).fetchone()
    return row["outcome"] if row else None


def latency() -> list[dict]:
    rows = []
    for number in range(1, LATENCY_RUNS + 1):
        stand = c.Stand()
        try:
            scene = c.Scene(stand, waiting=1)
            answered_at = scene.cancel()
            took = wait_status(scene, 0, "offered")
            rows.append({"run": number, "cancel_to_offer_ms": round(took * 1000), "cancel_answered_at": answered_at})
        finally:
            stand.close()
    return rows


def case(name: str, expectation: str, body) -> dict:
    stand = c.Stand()
    try:
        observed, ok = body(stand)
    finally:
        stand.close()
    result = {"case": name, "expected": expectation, "observed": observed, "ok": ok}
    print(result, flush=True)
    return result


def duplicate_release(stand: c.Stand):
    scene = c.Scene(stand, waiting=2)
    scene.cancel()
    wait_status(scene, 0, "offered")
    stand.db.execute(
        """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
           SELECT %s, topic, message_key, type, entity_id, entity_version, envelope FROM outbox WHERE id = %s""",
        (str(uuid.uuid4()), scene.release_id()),
    )
    time.sleep(5)
    count, statuses = len(scene.assignments()), [scene.status(n) for n in range(2)]
    return f"assignments={count}, statuses={statuses}", count == 1 and statuses == ["offered", "waiting"]


def duplicate_assignment(stand: c.Stand):
    scene = c.Scene(stand, waiting=1)
    scene.cancel()
    wait_status(scene, 0, "offered")
    send_assignment(stand, scene, 0, str(scene.assignments()[0]["assignment_id"]))
    time.sleep(4)
    offers = stand.db.execute(
        "SELECT count(*) AS n FROM outbox WHERE entity_id = %s AND type = 'seat.offered'", (scene.queue[0][1],)
    ).fetchone()["n"]
    return f"seat.offered events={offers}", offers == 1


def assignment_first(stand: c.Stand):
    scene = c.Scene(stand, waiting=1)
    assignment = send_assignment(stand, scene, 0)
    c.wait_for(lambda: applied(stand, assignment), 20, "applied")
    outcome, status = applied(stand, assignment), scene.status(0)
    return f"outcome={outcome}, status={status}", outcome == "no-free-seat" and status == "waiting"


def late_assignment(stand: c.Stand):
    scene = c.Scene(stand, waiting=1)
    user, enrollment = scene.queue[0]
    httpx.post(
        f"{c.WEB}/v1/enrollments/{enrollment}/cancel", headers=stand.headers(user), timeout=15
    ).raise_for_status()
    assignment = send_assignment(stand, scene, 0)
    c.wait_for(lambda: applied(stand, assignment), 20, "applied")
    outcome = applied(stand, assignment)
    return f"outcome={outcome}", outcome == "not-waiting"


def down(services: list[str], what: str):
    def run(stand: c.Stand):
        scene = c.Scene(stand, waiting=1)
        c.compose("stop", *services)
        try:
            asked = time.monotonic()
            scene.cancel()
            answered = time.monotonic() - asked
            time.sleep(DOWN_S)
            waited = scene.status(0) == "waiting"
            assigned_while_down = len(scene.assignments())
        finally:
            restarted = time.monotonic()
            c.compose("start", *services)
        wait_status(scene, 0, "offered", 60)
        took = time.monotonic() - restarted  # from the moment the start command was issued
        observed = (
            f"cancel answered in {answered * 1000:.0f} ms, waiting after {DOWN_S} s: {waited}, "
            f"assignments while down: {assigned_while_down}, offer {took:.1f} s after the start command was issued"
        )
        return observed, waited and answered < 2

    return run


def main() -> int:
    with c.experiment("integration") as (out, env):
        runs = latency()
        c.write_csv(out / "latency.csv", runs)
        values = [r["cancel_to_offer_ms"] for r in runs]
        cases = [
            case("duplicate-release", "one assignment, the second person keeps waiting", duplicate_release),
            case("duplicate-assignment", "one offer", duplicate_assignment),
            case("assignment-first", "skipped (no-free-seat), the person waits", assignment_first),
            case("late-assignment", "skipped (not-waiting)", late_assignment),
            case(
                "allocator-down", f"Web cancels at once, the queue waits {DOWN_S} s, then moves",
                down(c.COORDINATORS, "allocator"),
            ),
            case("web-down", f"the assignment waits in Kafka {DOWN_S} s, then is applied", down(["worker"], "web")),
        ]  # fmt: skip
        c.write_csv(out / "matrix.csv", cases)
        passed = all(r["ok"] for r in cases)
        summary = {
            "latency_ms": {
                "runs": len(values),
                "min": min(values),
                "median": c.percentile(values, 50),
                "max": max(values),
            }
        }
        c.write_json(
            out / "summary.json",
            {
                "experiment": "dpc-lab6/integration",
                "environment": env,
                "summary": summary,
                "cases": cases,
                "passed": passed,
            },
        )
        return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
