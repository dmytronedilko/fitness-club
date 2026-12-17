"""DPC lab 3 on the stand with EXECUTION=ray: the receiver, the retry after a lost executor, the limit.

Skipped when compute runs with EXECUTION=local. The fault test writes the marker through `docker compose exec`.
"""

import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from test_stack_entries import API, AUTH

pytestmark = [pytest.mark.stack, pytest.mark.ray]


def metrics() -> dict:
    return httpx.get(f"{API}/metrics", headers=AUTH, timeout=10).json()


@pytest.fixture(autouse=True)
def only_in_ray():
    if metrics().get("entries", {}).get("execution") != "ray":
        pytest.skip("compute runs with EXECUTION=local")


def put_effect(stand, entry_id):
    return stand.http.put(f"/v1/effects/{entry_id}", json={"check_ms": 1})


def state_of(stand, club, member):
    (inside,) = stand.db.execute("SELECT inside FROM club_load WHERE club_id = %s", (club,)).fetchone()
    (ledger,) = stand.db.execute("SELECT count(*) FROM visit_ledger WHERE club_id = %s", (club,)).fetchone()
    return inside, ledger, stand.visits_left(member)


def test_a_pass_goes_through_ray_and_makes_one_effect(stand):
    club, member = stand.club(), stand.member(visits=3)
    assert stand.final(stand.post(club, member))["state"] == "done"
    assert state_of(stand, club, member) == (1, 1, 2)


def test_the_executor_does_not_write_so_the_receiver_alone_changes_the_resource(stand):
    club, member = stand.club(), stand.member(visits=3)
    response = stand.post(club, member)
    stand.final(response)
    (effects,) = stand.db.execute(
        "SELECT count(*) FROM entry_effect WHERE entry_id = %s", (response.json()["id"],)
    ).fetchone()
    assert effects == 1


def test_a_second_delivery_of_the_same_effect_changes_nothing(stand):
    club, member = stand.club(), stand.member(visits=3)
    response = stand.post(club, member)
    entry = response.json()["id"]
    stand.final(response)
    again = put_effect(stand, entry)
    assert again.status_code == 200 and again.json()["replayed"] is True and again.json()["decision"] == "applied"
    assert state_of(stand, club, member) == (1, 1, 2)


def test_simultaneous_deliveries_of_one_effect_are_applied_once(stand):
    club, member = stand.club(), stand.member(visits=3)
    entry = f"{stand.tag}-e-1"
    stand.db.execute(
        "INSERT INTO entry_request (entry_id, member_id, club_id, direction, event_time, state) "
        "VALUES (%s, %s, %s, 'in', now(), 'processing')",
        (entry, member, club),
    )
    with ThreadPoolExecutor(8) as pool:
        answers = list(pool.map(lambda _: put_effect(stand, entry), range(8)))
    assert {a.status_code for a in answers} == {200}
    assert sorted(a.json()["replayed"] for a in answers) == [False] + [True] * 7
    assert state_of(stand, club, member) == (1, 1, 2)


def test_an_unknown_entry_has_no_effect(stand):
    assert put_effect(stand, f"{stand.tag}-nothing").status_code == 404


def test_the_effect_of_a_refused_pass_is_a_stored_refusal(stand):
    club, member = stand.club(), stand.member(visits=0)
    response = stand.post(club, member)
    final = stand.final(response)
    assert final["state"] == "rejected" and final["reason"] == "no-visits-left"
    again = put_effect(stand, response.json()["id"])
    assert again.json()["decision"] == "rejected" and again.json()["replayed"] is True


def test_the_executor_dies_after_the_effect_and_the_retry_changes_nothing_again(stand):
    club, member = stand.club(), stand.member(visits=3)
    subprocess.run(
        ["docker", "compose", "exec", "-T", "compute", "touch", "/faults/after_effect_before_ack"],
        check=True,
        timeout=60,
    )
    try:
        final = stand.final(stand.post(club, member), timeout=60)
    finally:
        subprocess.run(
            ["docker", "compose", "exec", "-T", "compute", "rm", "-f", "/faults/after_effect_before_ack"], timeout=60
        )
    assert final["state"] == "done"
    assert state_of(stand, club, member) == (1, 1, 2)
    hits = subprocess.run(
        ["docker", "compose", "logs", "--no-log-prefix", "--since", "2m", "compute", "ray-head", "ray-worker"],
        capture_output=True,
        text=True,
        timeout=60,
    ).stdout
    assert "after_effect_before_ack" in hits and "fault.hit" in hits


def test_no_more_tasks_than_the_limit_are_in_flight(stand):
    limit = metrics()["in_flight_limit"]
    club, member = stand.club(capacity=500), stand.member(visits=500)
    answers = [stand.post(club, member) for _ in range(40)]
    accepted = [a for a in answers if a.status_code == 202]
    assert accepted and {a.status_code for a in answers} <= {202, 429}
    peak = 0
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and metrics()["ray_tasks_in_flight"] + metrics()["queue_length"]:
        peak = max(peak, metrics()["ray_tasks_in_flight"])
        time.sleep(0.05)
    assert 0 < metrics()["ray_tasks_peak"] <= limit and peak <= limit
    stand.wait_settled()
    assert state_of(stand, club, member)[1] == len(accepted)
