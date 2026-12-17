"""О4.2, О4.3: the same event comes to the worker again and again; its effect must stay one.

At-least-once delivery means duplicates happen (the publisher died after the send and before the mark, the
broker redelivered after a rebalance, an operator replayed an event). Here they are made on purpose: a row of the
outbox is copied K times with the same event id and the publisher sends every copy. Two events are tried:
`visit.requested` (the effect is a charge in the external system and a credit) and `seat.offered` (the effect is a
notification). What is counted: copies of the event in the topic, external calls, credits taken, notifications.
"""

import time
from datetime import UTC, datetime

import httpx
from common import (
    WEB,
    auth,
    charge,
    effects,
    end_offsets,
    enroll,
    experiment,
    messages_since,
    restart_sim,
    sim_calls,
    wait_final,
    write_csv,
    write_json,
)

COPIES = 5


def copy_row(data, event_id: str, times: int) -> None:
    for _ in range(times):
        data.db.execute(
            """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
               SELECT id, topic, message_key, type, entity_id, entity_version, envelope FROM outbox
                WHERE id = %s AND published_at IS NOT NULL LIMIT 1""",
            (event_id,),
        )


def wait_published(data, event_id: str) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if (
            data.db.execute(
                "SELECT count(*) FROM outbox WHERE id = %s AND published_at IS NULL", (event_id,)
            ).fetchone()[0]
            == 0
        ):
            return
        time.sleep(0.2)
    raise RuntimeError("the copies were not published")


def visit_case(data) -> dict:
    (user,) = data.users(1)
    _, enrollment = enroll(data, user)
    operation = charge(user, enrollment).json()["id"]
    final, _ = wait_final(user, operation)
    time.sleep(1.5)
    event_id = str(
        data.db.execute(
            "SELECT id FROM outbox WHERE entity_id = %s AND type = 'visit.requested'", (operation,)
        ).fetchone()[0]
    )
    before_credits, before_notes = data.credits(user), data.notifications(user)
    before = end_offsets("domain-events")
    since = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    copy_row(data, event_id, COPIES)
    wait_published(data, event_id)
    time.sleep(6)  # time for the worker to read every copy
    in_topic = [m for m in messages_since(before) if m["event"]["id"] == event_id]
    sim = sim_calls(operation, since)
    return {
        "event": "visit.requested",
        "state": final["state"],
        "copies_sent_again": COPIES,
        "copies_in_topic": len(in_topic),
        "external_calls_after": sim["final"] + sim["repeat"],
        "external_effects_total": len(effects(operation)),
        "credits_changed_by_copies": before_credits - data.credits(user),
        "notifications_added_by_copies": len(data.notifications(user)) - len(before_notes),
        "marks": data.db.execute("SELECT count(*) FROM processed_messages WHERE event_id = %s", (event_id,)).fetchone()[
            0
        ],
    }


def offered_case(data) -> dict:
    first, second = data.users(2)
    class_id = data.gym_class(1, guarded=False)
    ids = []
    for user, fields in ((first, {}), (second, {"on_full": "waitlist"})):
        response = httpx.post(
            f"{WEB}/v1/enrollments",
            json={"class_id": class_id, **fields},
            headers={**auth(user), "Idempotency-Key": f"x-dup-{user}-key"},
            timeout=15,
        )
        response.raise_for_status()
        ids.append(response.json()["id"])
    httpx.post(f"{WEB}/v1/enrollments/{ids[0]}/cancel", headers=auth(first), timeout=15).raise_for_status()
    time.sleep(3)
    event_id = str(
        data.db.execute("SELECT id FROM outbox WHERE entity_id = %s AND type = 'seat.offered'", (ids[1],)).fetchone()[0]
    )
    before_notes = data.notifications(second)
    before = end_offsets("domain-events")
    copy_row(data, event_id, COPIES)
    wait_published(data, event_id)
    time.sleep(4)
    in_topic = [m for m in messages_since(before) if m["event"]["id"] == event_id]
    return {
        "event": "seat.offered",
        "state": "",
        "copies_sent_again": COPIES,
        "copies_in_topic": len(in_topic),
        "external_calls_after": 0,
        "external_effects_total": 0,
        "credits_changed_by_copies": 0,
        "notifications_added_by_copies": len(data.notifications(second)) - len(before_notes),
        "marks": data.db.execute("SELECT count(*) FROM processed_messages WHERE event_id = %s", (event_id,)).fetchone()[
            0
        ],
        "notifications_total": data.notifications(second).count("seat.offered"),
    }


def main() -> None:
    with experiment("duplicates") as (data, out, env):
        rows = []
        try:
            restart_sim(SIM_REJECT_SHARE=0)  # the visit must be charged to see the effect of the copies
            rows.append(visit_case(data))
            rows.append(offered_case(data))
        finally:
            restart_sim()
        for row in rows:
            print(row, flush=True)
        write_csv(out / "cases.csv", [{k: row.get(k, "") for k in rows[1]} for row in rows])
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "copies": COPIES,
                "cases": rows,
                "passed": all(
                    r["copies_in_topic"] == COPIES
                    and r["credits_changed_by_copies"] == 0
                    and r["notifications_added_by_copies"] == 0
                    and r["marks"] == 1
                    for r in rows
                )
                and rows[0]["external_calls_after"] == 0
                and rows[0]["external_effects_total"] == 1
                and rows[1]["notifications_total"] == 1,
            },
        )


if __name__ == "__main__":
    main()
