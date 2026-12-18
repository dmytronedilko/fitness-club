"""O6.2 and O6.3: a coordinator that was paused for longer than the lease wakes up and writes with its old generation.

    uv run --project backend python experiments/dpc_lab6/fencing.py

Scene: a class of one seat, the holder and two people in the queue (W1, W2). One run:
  1. the owner A of the role is told (a controlled fault) to wait 12 s after it has taken `seat.released` and
     before it reads the queue and writes;
  2. the holder cancels, A takes the message and waits; the container of A is paused (`docker pause`): the process
     is frozen, so it does not renew the lease;
  3. the lease expires, B becomes the owner (a new generation), registers it on the resource, reads the same message
     from the offset the resource has accepted and assigns the seat to W1;
  4. A is resumed. It still holds its old generation and writes: it reads the queue, finds W2 (W1 has an assignment)
     and tries to give the seat to W2.
Protected: the resource checks the generation in the transaction of the write and rejects A. Without protection
(`FENCING=off` on the coordinators AND a class created with `guarded = false`: test data only) A's write is accepted.
The invariants of the history are checked by `GET /v1/history/check?after=<seq before the run>`.
"""

import csv
import json
import time
from datetime import UTC, datetime

import common as c
import httpx

RUNS = 3
MODES = [("protected", "on", True), ("unprotected", "off", False)]


def story(since: datetime, scene: c.Scene) -> list[dict]:
    """The log lines of the coordinators and of the worker about this release, ordered by the Lamport stamp."""
    text = c.compose(
        "logs", "--no-log-prefix", "--since", since.strftime("%Y-%m-%dT%H:%M:%SZ"), *c.COORDINATORS, "worker"
    )
    lines = []
    for raw in text.splitlines():
        if not raw.startswith("{"):
            continue
        event = json.loads(raw)
        mine = event.get("class_id") == scene.class_id or event.get("enrollment_id") in {q[1] for q in scene.queue}
        if "lamport" in event and (mine or event["event"].startswith("coordinator.") and "class_id" not in event):
            lines.append(event)
    return sorted(lines, key=lambda e: (e["lamport"], e["instance"], e["time"]))


def run(mode: str, number: int, keep_story: bool) -> dict:
    stand = c.Stand()
    try:
        scene = c.Scene(stand, waiting=2, guarded=mode == "protected")
        before = c.last_seq()
        started = datetime.now(UTC)
        state = c.coordinator()
        paused, first_generation = state["owner"], state["generation"]
        c.compose("exec", "-T", paused, "sh", "-c", f"echo '{paused} 12' > /faults/slow_allocator")
        t0 = time.monotonic()
        scene.cancel()
        c.wait_for(
            lambda: c.compose("exec", "-T", paused, "sh", "-c", "test -e /faults/slow_allocator || echo gone").strip(),
            20, "the coordinator took the message",
        )  # fmt: skip
        c.compose("pause", paused)
        paused_at = time.monotonic() - t0
        other = c.wait_for(lambda: (s := c.coordinator())["owner"] not in {None, paused} and s, 40, "the new owner")
        takeover_s = time.monotonic() - t0 - paused_at
        c.wait_for(lambda: scene.assignments(), 20, "the new owner assigned the seat")
        c.compose("unpause", paused)
        c.wait_for(
            lambda: [r for r in c.history(before) if r["owner"] == paused and r["op"] in {"assign", "skip"}],
            40, "the resumed coordinator wrote",
        )  # fmt: skip
        time.sleep(4)  # the offers of Web
        rows = [r for r in c.history(before) if r["class_id"] == scene.class_id or r["op"] == "register"]
        checked = c.check_history(before)
        mine = [r for r in rows if r["op"] == "assign"]
        outcomes = {
            r["assignment_id"]: r["outcome"]
            for r in stand.db.execute(
                "SELECT a.assignment_id::text, a.outcome FROM applied_assignment a "
                "JOIN enrollment e ON e.id = a.enrollment_id WHERE e.class_id = %s",
                (scene.class_id,),
            ).fetchall()
        }
        result = {
            "mode": mode, "run": number, "paused_owner": paused, "new_owner": other["owner"],
            "generation_before": first_generation, "generation_after": other["generation"],
            "seconds_until_new_owner_after_pause": round(takeover_s, 2),
            "accepted_assignments": sum(r["accepted"] for r in mine),
            "rejected_assignments": sum(not r["accepted"] for r in mine),
            "rejected_reasons": ",".join(sorted({r["reason"] for r in mine if not r["accepted"]})),
            "old_generation_accepted_after_new_registered": sum(
                r["accepted"] and r["owner"] == paused and r["generation"] == first_generation for r in mine
            ),
            "people_with_an_assignment": len({r["enrollment_id"] for r in mine if r["accepted"]}),
            "web_offers": len(scene.offered()), "web_outcomes": ",".join(sorted(outcomes.values())),
            "check_ok": checked["ok"], "check_violations": " | ".join(checked["violations"]),
        }  # fmt: skip
        with (c.RESULTS / "fencing" / f"history_{mode}_{number}.json").open("w", encoding="utf-8") as file:
            json.dump(rows, file, ensure_ascii=False, indent=1, default=str)
        if keep_story:
            lines = story(started, scene)
            with (c.RESULTS / "fencing" / "lamport_story.csv").open("w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(
                    file, fieldnames=["lamport", "instance", "event", "generation", "detail", "time"]
                )
                writer.writeheader()
                for e in lines:
                    detail = e.get("reason") or e.get("outcome") or e.get("enrollment_id") or ""
                    writer.writerow({k: e.get(k, "") for k in writer.fieldnames} | {"detail": detail})
        return result
    finally:
        c.compose("unpause", *c.COORDINATORS, check=False)
        stand.close()


def main() -> int:
    results = []
    with c.experiment("fencing") as (out, env):
        try:
            for mode, fencing, _ in MODES:
                c.set_coordinators(FENCING=fencing)
                for number in range(1, RUNS + 1):
                    result = run(mode, number, keep_story=mode == "protected" and number == 1)
                    results.append(result)
                    print(result, flush=True)
        finally:
            c.set_coordinators()
        c.write_csv(out / "runs.csv", results)
        protected = [r for r in results if r["mode"] == "protected"]
        unprotected = [r for r in results if r["mode"] == "unprotected"]
        passed = (
            all(r["rejected_assignments"] == 1 and r["accepted_assignments"] == 1 and r["check_ok"] for r in protected)
            and all(r["old_generation_accepted_after_new_registered"] == 0 for r in protected)
            and all(r["web_offers"] == 1 for r in protected)
            and all(not r["check_ok"] and r["accepted_assignments"] == 2 for r in unprotected)
        )  # fmt: skip
        c.write_json(
            out / "summary.json",
            {"experiment": "dpc-lab6/fencing", "environment": env, "runs": results, "passed": passed},
        )
        return 0 if passed else 1


if __name__ == "__main__":
    httpx.get(f"{c.API}/health", timeout=5).raise_for_status()
    raise SystemExit(main())
