"""О4.3, Д4.4: the external system is unavailable; a short outage is lived through, a long one ends in quarantine.

The worker tries an event WORKER_ATTEMPTS times with a pause WORKER_PAUSE_S between the tries (3 times and 2 s
in compose). Case `short`: the simulator is down for 3 s, the third try finds it back. Case `long`: it is down for
a minute, the third try fails, the event goes to quarantine with the reason (the table and the topic
`domain-events.dlq`), the operation fails with the reason `external-unavailable`. Then the simulator is back, an
operator replays the event: `python -m fitclub.jobs.replay <id>` puts it into the outbox with the SAME id and the
operation is completed once.
"""

import time
from datetime import UTC, datetime

import httpx
from common import (
    COMPOSE,
    SIM,
    auth,
    charge,
    effects,
    end_offsets,
    enroll,
    experiment,
    logs,
    messages_since,
    restart_sim,
    sh,
    wait_final,
    write_csv,
    write_json,
)


def now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def attempts(since: str) -> list[dict]:
    return [
        line for line in logs("worker", since) if line.get("event") in {"worker.attempt_failed", "event.quarantined"}
    ]


def seconds_between(lines: list[dict]) -> list[float]:
    moments = [datetime.fromisoformat(line["time"]).timestamp() for line in lines]
    return [round(b - a, 2) for a, b in zip(moments, moments[1:], strict=False)]


def short_case(data) -> dict:
    (user,) = data.users(1)
    _, enrollment = enroll(data, user)
    time.sleep(1.5)
    since = now()
    httpx.post(f"{SIM}/admin/unavailable", params={"seconds": 3}, timeout=5).raise_for_status()
    started = time.monotonic()
    operation = charge(user, enrollment).json()["id"]
    final, _ = wait_final(user, operation)
    total = time.monotonic() - started
    failed = [line for line in attempts(since) if line["event"] == "worker.attempt_failed"]
    return {
        "case": "short outage, 3 s",
        "outage_s": 3,
        "failed_attempts": len(failed),
        "pauses_between_attempts_s": seconds_between(failed),
        "quarantined": data.db.execute(
            "SELECT count(*) FROM quarantine WHERE envelope #>> '{data,user_id}' = %s", (user,)
        ).fetchone()[0],
        "final_state": final["state"],
        "external_effects": len(effects(operation)),
        "credits_taken": 10 - data.credits(user),
        "seconds_to_final": round(total, 2),
    }


def long_case(data) -> tuple[dict, list[dict]]:
    (user,) = data.users(1)
    _, enrollment = enroll(data, user)
    time.sleep(1.5)
    since = now()
    before = end_offsets("domain-events", "domain-events.dlq")
    httpx.post(f"{SIM}/admin/unavailable", params={"seconds": 60}, timeout=5).raise_for_status()
    operation = charge(user, enrollment).json()["id"]
    final, to_quarantine = wait_final(user, operation)
    event_id = str(
        data.db.execute(
            "SELECT id FROM outbox WHERE entity_id = %s AND type = 'visit.requested'", (operation,)
        ).fetchone()[0]
    )
    held = data.db.execute(
        "SELECT reason, attempts, replayed_at FROM quarantine WHERE event_id = %s", (event_id,)
    ).fetchone()
    failed = [line for line in attempts(since) if line["event"] == "worker.attempt_failed"]
    time.sleep(2)
    in_dlq = [m for m in messages_since(before) if m["topic"] == "domain-events.dlq"]
    row = {
        "case": "long outage, 60 s",
        "outage_s": 60,
        "failed_attempts": len(failed),
        "pauses_between_attempts_s": seconds_between(failed),
        "state_after_attempts": final["state"],
        "reason_of_operation": final["reason"],
        "quarantine_reason": held[0],
        "quarantine_attempts": held[1],
        "seconds_to_quarantine": round(to_quarantine, 2),
        "messages_in_dlq_topic": len(in_dlq),
        "dlq_carries_original_id": bool(in_dlq) and in_dlq[0]["event"]["data"]["event"]["id"] == event_id,
        "external_effects_before_replay": len(effects(operation)),
    }
    # the simulator is back, the operator replays the event
    httpx.post(f"{SIM}/admin/unavailable", params={"seconds": 0}, timeout=5).raise_for_status()
    before = end_offsets("domain-events")
    sh(*COMPOSE, "exec", "-T", "worker", "python", "-m", "fitclub.jobs.replay", event_id)
    replayed = data.db.execute("SELECT replayed_at FROM quarantine WHERE event_id = %s", (event_id,)).fetchone()[0]
    deadline = time.monotonic() + 60
    state = final
    while time.monotonic() < deadline:
        state = httpx.get(f"http://localhost:8080/v1/operations/{operation}", headers=auth(user), timeout=10).json()
        if state["state"] == "succeeded":
            break
        time.sleep(0.5)
    again = [m for m in messages_since(before) if m["event"]["id"] == event_id]
    row |= {
        "replayed_marked": replayed is not None,
        "replayed_event_ids": sorted({m["event"]["id"] for m in again}) == [event_id],
        "final_state_after_replay": state["state"],
        "external_effects_after_replay": len(effects(operation)),
        "credits_taken": 10 - data.credits(user),
        "visit_charged_notifications": data.notifications(user).count("visit.charged"),
        "marks": data.db.execute("SELECT count(*) FROM processed_messages WHERE event_id = %s", (event_id,)).fetchone()[
            0
        ],
    }
    return row, failed


def main() -> None:
    with experiment("outage") as (data, out, env):
        try:
            restart_sim(SIM_REJECT_SHARE=0)
            short = short_case(data)
            long, failed = long_case(data)
        finally:
            restart_sim()
        print(short, flush=True)
        print(long, flush=True)
        write_csv(
            out / "attempts.csv",
            [
                {
                    "time": line["time"],
                    "event_id": line["event_id"],
                    "attempt": line["attempt"],
                    "reason": line["reason"],
                }
                for line in failed
            ],
        )
        write_json(
            out / "summary.json",
            {
                "environment": env,
                "attempts_limit": 3,
                "pause_s": 2,
                "short": short,
                "long": long,
                "passed": short["final_state"] == "succeeded"
                and short["quarantined"] == 0
                and short["external_effects"] == 1
                and long["failed_attempts"] == 3
                and long["state_after_attempts"] == "failed"
                and long["messages_in_dlq_topic"] == 1
                and long["dlq_carries_original_id"]
                and long["replayed_event_ids"]
                and long["final_state_after_replay"] == "succeeded"
                and long["external_effects_after_replay"] == 1
                and long["credits_taken"] == 1
                and long["visit_charged_notifications"] == 1
                and long["marks"] == 1
                and all(p >= 2 for p in long["pauses_between_attempts_s"]),
            },
        )


if __name__ == "__main__":
    main()
