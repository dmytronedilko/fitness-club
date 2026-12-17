"""О4.4 and О4.2: the publisher dies after it took the events from the outbox and before it sent them.

One trial: a class with one seat, one person enrolled, a second one waiting. The fault `publisher_before_send`
is armed and the first person cancels: the seat is released and offered to the second one, which writes
`seat.released` and `seat.offered` into the outbox in the transaction of the cancel. The publisher takes the
rows, dies, Docker starts it again. What is checked afterwards: both events are published, each exactly once in
the topic (the process died before the send, so nothing was sent twice), the id of the event did not change,
the second person got one notification.
"""

import time
from datetime import UTC, datetime

import httpx
from common import (
    WEB,
    arm,
    auth,
    end_offsets,
    experiment,
    logs,
    messages_since,
    sh,
    write_csv,
    write_json,
)

TRIALS = 5


def settled(data, ids: list[str]) -> bool:
    row = data.db.execute(
        "SELECT count(*) FROM outbox WHERE published_at IS NULL AND entity_id = ANY(%s)", (ids,)
    ).fetchone()
    return row[0] == 0


def wait_for(condition, seconds: float) -> float | None:
    started = time.monotonic()
    while time.monotonic() - started < seconds:
        if condition():
            return time.monotonic() - started
        time.sleep(0.1)
    return None


def trial(data, number: int) -> dict:
    first, second = data.users(2)
    class_id = data.gym_class(1, guarded=False)
    ids = []
    for user, fields in ((first, {}), (second, {"on_full": "waitlist"})):
        response = httpx.post(
            f"{WEB}/v1/enrollments",
            json={"class_id": class_id, **fields},
            headers={**auth(user), "Idempotency-Key": f"x-{number}-{user}-key"},
            timeout=15,
        )
        response.raise_for_status()
        ids.append(response.json()["id"])
    assert wait_for(lambda: settled(data, ids), 15) is not None, "the first events were not published"
    before = end_offsets("domain-events", "seat-events")
    since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    arm("publisher_before_send")
    cancelled = time.monotonic()
    httpx.post(f"{WEB}/v1/enrollments/{ids[0]}/cancel", headers=auth(first), timeout=15).raise_for_status()
    seen = {
        "seat.released": data.db.execute(
            "SELECT id FROM outbox WHERE entity_id = %s AND type = 'seat.released'", (ids[0],)
        ).fetchone()[0],
        "seat.offered": data.db.execute(
            "SELECT id FROM outbox WHERE entity_id = %s AND type = 'seat.offered'", (ids[1],)
        ).fetchone()[0],
    }
    published_after = wait_for(lambda: settled(data, ids), 60)
    latency = time.monotonic() - cancelled
    time.sleep(1)
    topic = [m for m in messages_since(before) if m["event"]["id"] in {str(v) for v in seen.values()}]
    log = logs("publisher", since)
    hit = [line for line in log if line.get("event") == "fault.hit"]
    started = [line for line in log if line.get("event") == "process.started"]
    copies = {kind: sum(1 for m in topic if m["event"]["id"] == str(event_id)) for kind, event_id in seen.items()}
    ids_after = {
        kind: str(data.db.execute("SELECT id FROM outbox WHERE id = %s", (event_id,)).fetchone()[0])
        for kind, event_id in seen.items()
    }
    return {
        "trial": number,
        "fault_hit": len(hit),
        "publisher_restarts": len(started),
        "published": published_after is not None,
        "seconds_cancel_to_published": round(latency if published_after is not None else -1, 2),
        "copies_seat_released": copies["seat.released"],
        "copies_seat_offered": copies["seat.offered"],
        "same_event_ids": all(ids_after[k] == str(seen[k]) for k in seen),
        "outbox_rows": data.db.execute("SELECT count(*) FROM outbox WHERE entity_id = ANY(%s)", (ids,)).fetchone()[0],
        "notifications_offer_for_second": data.notifications(second).count("seat.offered"),
    }


def main() -> None:
    with experiment("publisher-fault") as (data, out, env):
        rows = []
        for number in range(1, TRIALS + 1):
            rows.append(trial(data, number))
            print(rows[-1], flush=True)
        sh("docker", "compose", "--profile", "core", "ps", "publisher")
        write_csv(out / "trials.csv", rows)
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "trials": TRIALS,
                "fault": "publisher_before_send",
                "published_after_s": {
                    "min": min(r["seconds_cancel_to_published"] for r in rows),
                    "max": max(r["seconds_cancel_to_published"] for r in rows),
                },
                "passed": all(
                    r["fault_hit"] == 1
                    and r["published"]
                    and r["copies_seat_released"] == 1
                    and r["copies_seat_offered"] == 1
                    and r["same_event_ids"]
                    and r["notifications_offer_for_second"] == 1
                    for r in rows
                ),
            },
        )


if __name__ == "__main__":
    main()
