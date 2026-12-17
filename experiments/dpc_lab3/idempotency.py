"""Д3.3: Idempotency-Key is kept between the attempts of a client.

A. 50 keys, every one sent 4 times one after another with the same body (the answer of the first attempt is
   "lost" for the client): 50 rows of entry_request, the same id in all 4 answers, 50 visits debited.
B. The same 50 keys with another body: 409 `idempotency-key-reuse`, nothing is added.
C. 20 more keys, 8 simultaneous duplicates of each: one acceptance per key.
D. The same request without a key twice: 409 `duplicate-entry` as before.
"""

from concurrent.futures import ThreadPoolExecutor

import httpx
from common import API, AUTH, body, environment, experiment, restart_ray, write_json

with experiment("idempotency") as (data, out):
    env = environment()
    restart_ray(QUEUE_CAPACITY=400)
    club = data.club(capacity=200)
    http = httpx.Client(base_url=API, headers=AUTH, timeout=60, limits=httpx.Limits(max_connections=32))
    members = data.members(71, visits=5)
    a_members, c_members = members[:50], members[50:]

    def send(payload, key):
        return http.post("/v1/entries", json=payload, headers={"Idempotency-Key": key} if key else {})

    # A
    payloads = {m: body(club, m) for m in a_members}
    same_id = all(
        {send(p, f"{data.tag}-a-{i:04d}").json()["id"] for _ in range(4)} == {p["entry_id"]}
        for i, p in enumerate(payloads.values())
    )
    # B
    conflicts = [send({**body(club, m)}, f"{data.tag}-a-{i:04d}") for i, m in enumerate(a_members)]
    b_ok = all(r.status_code == 409 and r.json()["type"].endswith("/idempotency-key-reuse") for r in conflicts)
    # C
    c_payloads = {m: body(club, m) for m in c_members[:20]}
    c_answers = []
    for i, p in enumerate(c_payloads.values()):
        with ThreadPoolExecutor(8) as pool:
            c_answers.append(list(pool.map(lambda _, p=p, i=i: send(p, f"{data.tag}-c-{i:04d}"), range(8))))
    c_ok = all({r.status_code for r in rs} == {202} and len({r.json()["id"] for r in rs}) == 1 for rs in c_answers)
    # D
    d_payload = body(club, c_members[20])
    d = [send(d_payload, "").status_code, send(d_payload, "").status_code]
    data.wait_settled()
    (requests,) = data.db.execute("SELECT count(*) FROM entry_request WHERE club_id = %s", (club,)).fetchone()
    (debited,) = data.db.execute(
        "SELECT sum(5 - entries_left) FROM club_pass WHERE member_id = ANY(%s)", (members,)
    ).fetchone()
    (ledger,) = data.db.execute("SELECT count(*) FROM visit_ledger WHERE club_id = %s", (club,)).fetchone()
    expected = 50 + 20 + 1
    passed = same_id and b_ok and c_ok and d == [202, 409] and requests == expected == ledger == int(debited)
    write_json(
        out / "summary.json",
        {
            "environment": env,
            "A_same_id_in_all_4_answers": same_id,
            "B_other_body_all_409": b_ok,
            "C_simultaneous_one_acceptance": c_ok,
            "D_without_key_statuses": d,
            "entry_request_rows": requests,
            "expected_rows": expected,
            "ledger_rows": ledger,
            "visits_debited": int(debited),
            "passed": passed,
        },
    )
    print(same_id, b_ok, c_ok, d, requests, expected, ledger, debited, "passed" if passed else "FAILED")
