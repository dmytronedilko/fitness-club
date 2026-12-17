"""DPC lab 3, Д3.3: Idempotency-Key on POST /v1/entries. Works in both executions (local and ray)."""

import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import pytest
from test_stack_entries import assert_problem

pytestmark = pytest.mark.stack


def body(stand, club, member, entry_id):
    return {
        "entry_id": entry_id,
        "member_id": member,
        "club_id": club,
        "direction": "in",
        "event_time": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }


def key() -> str:
    return "k-" + uuid.uuid4().hex


def test_the_same_key_and_body_give_the_same_answer_and_one_debit(stand):
    club, member = stand.club(), stand.member(visits=3)
    entry = f"{stand.tag}-e-1"
    payload, k = body(stand, club, member, entry), key()
    first = stand.http.post("/v1/entries", json=payload, headers={"Idempotency-Key": k})
    again = stand.http.post("/v1/entries", json=payload, headers={"Idempotency-Key": k})
    assert first.status_code == again.status_code == 202
    assert first.json()["id"] == again.json()["id"] == entry
    assert again.headers["location"] == first.headers["location"]
    stand.accepted.append(entry)
    assert stand.final(first)["state"] == "done"
    stand.http.post("/v1/entries", json=payload, headers={"Idempotency-Key": k})  # after the end: still the same
    assert stand.visits_left(member) == 2


def test_the_same_key_with_another_body_is_a_conflict(stand):
    club, member = stand.club(), stand.member(visits=3)
    k = key()
    first = stand.http.post(
        "/v1/entries", json=body(stand, club, member, f"{stand.tag}-e-1"), headers={"Idempotency-Key": k}
    )
    stand.accepted.append(f"{stand.tag}-e-1")
    other = stand.http.post(
        "/v1/entries", json=body(stand, club, member, f"{stand.tag}-e-2"), headers={"Idempotency-Key": k}
    )
    assert first.status_code == 202
    assert_problem(other, 409, "idempotency-key-reuse")


def test_simultaneous_duplicates_are_accepted_once(stand):
    club, member = stand.club(), stand.member(visits=3)
    entry = f"{stand.tag}-e-1"
    payload, k = body(stand, club, member, entry), key()
    stand.accepted.append(entry)

    def send(_):
        return stand.http.post("/v1/entries", json=payload, headers={"Idempotency-Key": k})

    with ThreadPoolExecutor(8) as pool:
        answers = list(pool.map(send, range(8)))
    assert {a.status_code for a in answers} == {202}, [a.text for a in answers]
    assert {a.json()["id"] for a in answers} == {entry}
    assert stand.final(answers[0])["state"] == "done"
    (rows,) = stand.db.execute("SELECT count(*) FROM entry_request WHERE entry_id = %s", (entry,)).fetchone()
    assert rows == 1 and stand.visits_left(member) == 2


def test_without_a_key_a_repeated_entry_id_is_still_a_conflict(stand):
    club, member = stand.club(), stand.member()
    entry = f"{stand.tag}-e-1"
    assert stand.post(club, member, entry_id=entry).status_code == 202
    assert_problem(stand.post(club, member, entry_id=entry), 409, "duplicate-entry")


def test_a_malformed_key_is_refused(stand):
    club, member = stand.club(), stand.member()
    answer = stand.http.post(
        "/v1/entries", json=body(stand, club, member, f"{stand.tag}-e-1"), headers={"Idempotency-Key": "short"}
    )
    assert_problem(answer, 400, "idempotency-key-invalid")
