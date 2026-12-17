"""О3.1 and О3.3: every pass makes one effect, and a repeated delivery of it changes nothing.

60 passes of different visitors go through Ray. Then the effect of every accepted pass is delivered
again: three times one after another and eight times at once. After that the sums of the database are
compared with the number of passes: debited visits, people inside, rows of the ledger.
"""

from concurrent.futures import ThreadPoolExecutor

import httpx
from common import API, AUTH, environment, experiment, restart_ray, run_load, write_json

PASSES = 60

with experiment("effects") as (data, out):
    env = environment()
    restart_ray(QUEUE_CAPACITY=200)
    club = data.club(capacity=PASSES)
    members = data.members(PASSES, visits=5)
    load = run_load(club, members, concurrency=20)
    data.wait_settled()
    states = dict(data.states())

    def counts() -> dict:
        (inside,) = data.db.execute("SELECT inside FROM club_load WHERE club_id = %s", (club,)).fetchone()
        (ledger,) = data.db.execute("SELECT count(*) FROM visit_ledger WHERE club_id = %s", (club,)).fetchone()
        (debited,) = data.db.execute(
            "SELECT sum(5 - entries_left) FROM club_pass WHERE member_id = ANY(%s)", (members,)
        ).fetchone()
        (effects,) = data.db.execute(
            "SELECT count(*) FROM entry_effect WHERE entry_id = ANY(%s)", (load["accepted"],)
        ).fetchone()
        return {"inside": inside, "ledger_rows": ledger, "visits_debited": int(debited or 0), "effects": effects}

    first = counts()
    with httpx.Client(base_url=API, headers=AUTH, timeout=60) as http:
        replayed = 0
        for _ in range(3):
            for entry in load["accepted"]:
                answer = http.put(f"/v1/effects/{entry}", json={"check_ms": 1}).json()
                replayed += answer["replayed"]
        after_sequential = counts()

        def deliver(entry):
            return http.put(f"/v1/effects/{entry}", json={"check_ms": 1}).json()["replayed"]

        with ThreadPoolExecutor(8) as pool:
            replies = [r for entry in load["accepted"][:10] for r in pool.map(deliver, [entry] * 8)]
        after_concurrent = counts()
    passed = (
        states.get("done") == PASSES
        and first == after_sequential == after_concurrent
        and first["inside"] == first["ledger_rows"] == first["visits_debited"] == first["effects"] == PASSES
        and replayed == 3 * PASSES
        and all(replies)
    )
    write_json(
        out / "summary.json",
        {
            "environment": env,
            "passes": PASSES,
            "states": states,
            "statuses": dict(load["statuses"]),
            "after_first_delivery": first,
            "after_3x_sequential_redelivery": after_sequential,
            "after_8x_concurrent_redelivery_of_10_effects": after_concurrent,
            "redeliveries_answered_replayed": replayed + sum(replies),
            "redeliveries_sent": 3 * PASSES + len(replies),
            "passed": passed,
        },
    )
    print(first, after_sequential, after_concurrent, "passed" if passed else "FAILED")
