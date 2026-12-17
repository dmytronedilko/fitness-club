"""О3.4: the executor dies after the effect is recorded and before the task is acknowledged.

Five times: the marker /faults/after_effect_before_ack is put in, one pass is sent, and we wait for the
final state. The checks after every run: the request is done, one row of the ledger, one visit debited,
the visitor inside once, the invariant 0 <= inside <= capacity, and the fault was really hit (a line
`fault.hit` in the logs of the cluster). A second series does the same for 10 passes sent at once while
only ONE marker exists: one of them is hit, the other nine are not.
"""

import time

from common import environment, experiment, restart_ray, run_load, sh, write_csv, write_json

MARK = "/faults/after_effect_before_ack"


def hits_since(moment: str, services: tuple[str, ...] = ("ray-head", "ray-worker")) -> int:
    """Lines `fault.hit` in the logs of the nodes where the executor died."""
    logs = sh(
        "docker",
        "compose",
        "--profile",
        "core",
        "--profile",
        "ray",
        "logs",
        "--no-log-prefix",
        "--since",
        moment,
        *services,
    )
    return sum("fault.hit" in line and "after_effect_before_ack" in line for line in logs.splitlines())


def in_marker() -> bool:
    return (
        sh("docker", "compose", "exec", "-T", "compute", "sh", "-c", f"test -e {MARK} && echo yes || echo no").strip()
        == "yes"
    )


with experiment("after-effect") as (data, out):
    env = environment()
    restart_ray()
    club = data.club(capacity=20)
    rows = []
    for attempt in range(1, 6):
        (member,) = data.members(1, visits=3)
        sh("docker", "compose", "exec", "-T", "compute", "touch", MARK)
        since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        began = time.monotonic()
        load = run_load(club, [member], concurrency=1)
        data.wait_settled()
        took = time.monotonic() - began
        (state,) = data.db.execute(
            "SELECT state FROM entry_request WHERE entry_id = %s", (load["accepted"][0],)
        ).fetchone()
        (ledger,) = data.db.execute(
            "SELECT count(*) FROM visit_ledger WHERE entry_id = %s", (load["accepted"][0],)
        ).fetchone()
        (left,) = data.db.execute("SELECT entries_left FROM club_pass WHERE member_id = %s", (member,)).fetchone()
        (inside, capacity) = data.db.execute(
            "SELECT inside, capacity FROM club_load WHERE club_id = %s", (club,)
        ).fetchone()
        rows.append(
            {
                "attempt": attempt,
                "state": state,
                "ledger_rows": ledger,
                "visits_debited": 3 - left,
                "inside": inside,
                "capacity": capacity,
                "marker_consumed": not in_marker(),
                "fault_hits": hits_since(since),
                "seconds_to_final": round(took, 2),
            }
        )
    write_csv(out / "attempts.csv", rows)

    # one marker, ten passes: the fault is single-shot
    members = data.members(10, visits=3)
    sh("docker", "compose", "exec", "-T", "compute", "touch", MARK)
    since = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    load = run_load(club, members, concurrency=10)
    data.wait_settled()
    (ledger,) = data.db.execute(
        "SELECT count(*) FROM visit_ledger WHERE entry_id = ANY(%s)", (load["accepted"],)
    ).fetchone()
    (done,) = data.db.execute(
        "SELECT count(*) FROM entry_request WHERE entry_id = ANY(%s) AND state = 'done'", (load["accepted"],)
    ).fetchone()
    burst = {
        "passes": 10,
        "done": done,
        "ledger_rows": ledger,
        "fault_hits": hits_since(since),
        "marker_consumed": not in_marker(),
    }

    passed = (
        all(
            r["state"] == "done"
            and r["ledger_rows"] == 1
            and r["visits_debited"] == 1
            and r["fault_hits"] == 1
            and r["marker_consumed"]
            and 0 <= r["inside"] <= r["capacity"]
            for r in rows
        )
        and burst["done"] == burst["ledger_rows"] == 10
        and burst["fault_hits"] == 1
    )
    write_json(out / "summary.json", {"environment": env, "attempts": rows, "burst": burst, "passed": passed})
    print(rows, burst, "passed" if passed else "FAILED")
