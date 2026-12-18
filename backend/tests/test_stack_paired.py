"""Web lab 6 on the running stand: paired enrollment (two seats), the client of the previous version, the flag."""

import json
import uuid
from pathlib import Path

import httpx
import pytest
from test_stack_enrollments import WEB, Stand, assert_problem, auth, enroll

pytestmark = pytest.mark.stack

COMPAT = json.loads((Path(__file__).parent / "compat" / "v0.4.0_requests.json").read_text(encoding="utf-8"))


@pytest.fixture
def stand():
    s = Stand()
    yield s
    s.close()


def cancel(user: str, enrollment_id: str) -> httpx.Response:
    return httpx.post(f"{WEB}/v1/enrollments/{enrollment_id}/cancel", headers=auth(user))


def counters(stand: Stand, class_id: str) -> tuple[int, int]:
    return stand.db.execute("SELECT enrolled, offered FROM gym_class WHERE id = %s", (class_id,)).fetchone()


def status(stand: Stand, enrollment_id: str) -> str:
    return stand.db.execute("SELECT status FROM enrollment WHERE id = %s", (enrollment_id,)).fetchone()[0]


# --- O6.1 the new behaviour


def test_a_paired_enrollment_takes_two_seats(stand):
    class_id = stand.gym_class(capacity=3)
    user, partner = stand.user(), stand.user()
    response = enroll(user, class_id, partner_user_id=partner)
    assert response.status_code == 201, response.text
    body = response.json()
    assert (body["seats"], body["partner_user_id"], body["status"]) == (2, partner, "enrolled")
    assert counters(stand, class_id) == (2, 0)
    assert enroll(stand.user(), class_id).status_code == 201  # the last seat
    assert_problem(enroll(stand.user(), class_id), 409, "class-full")


def test_a_paired_enrollment_does_not_take_half_of_the_last_seats(stand):
    class_id = stand.gym_class(capacity=2)
    assert enroll(stand.user(), class_id).status_code == 201
    user, partner = stand.user(), stand.user()
    assert_problem(enroll(user, class_id, partner_user_id=partner), 409, "class-full")
    queued = enroll(user, class_id, partner_user_id=partner, on_full="waitlist")
    assert queued.status_code == 201 and queued.json()["status"] == "waiting" and queued.json()["seats"] == 2
    assert counters(stand, class_id) == (1, 0)


def test_the_queue_is_not_overtaken_a_pair_at_the_head_waits_for_two_seats(stand):
    class_id = stand.gym_class(capacity=2)
    holder_a, holder_b = stand.user(), stand.user()
    a, b = enroll(holder_a, class_id).json()["id"], enroll(holder_b, class_id).json()["id"]
    pair_user, partner, single = stand.user(), stand.user(), stand.user()
    pair = enroll(pair_user, class_id, partner_user_id=partner, on_full="waitlist").json()["id"]
    one = enroll(single, class_id, on_full="waitlist").json()["id"]
    cancel(holder_a, a)  # one seat is free, the pair needs two, the single person behind may not overtake
    assert (status(stand, pair), status(stand, one)) == ("waiting", "waiting")
    assert counters(stand, class_id) == (1, 0)
    cancel(holder_b, b)  # two seats: the pair gets the offer for BOTH
    assert (status(stand, pair), status(stand, one)) == ("offered", "waiting")
    assert counters(stand, class_id) == (0, 2)


def test_accepting_and_cancelling_a_pair_moves_two_seats(stand):
    class_id = stand.gym_class(capacity=2)
    holder_a, holder_b = stand.user(), stand.user()
    a, b = enroll(holder_a, class_id).json()["id"], enroll(holder_b, class_id).json()["id"]
    user, partner = stand.user(), stand.user()
    pair = enroll(user, class_id, partner_user_id=partner, on_full="waitlist").json()["id"]
    cancel(holder_a, a)
    cancel(holder_b, b)
    accepted = httpx.post(f"{WEB}/v1/enrollments/{pair}/accept", headers={**auth(user), "If-Match": "*"})
    assert accepted.status_code == 200, accepted.text
    assert counters(stand, class_id) == (2, 0)
    assert cancel(user, pair).status_code == 200
    assert counters(stand, class_id) == (0, 0)


def test_the_partner_must_be_another_existing_person(stand):
    class_id = stand.gym_class(capacity=3)
    user = stand.user()
    assert_problem(enroll(user, class_id, partner_user_id=user), 422, "invalid-partner")
    assert_problem(enroll(user, class_id, partner_user_id=f"{stand.tag}-nobody"), 422, "invalid-partner")
    assert counters(stand, class_id) == (0, 0)


def test_a_replayed_paired_request_does_not_take_the_seats_twice(stand):
    class_id = stand.gym_class(capacity=4)
    user, partner = stand.user(), stand.user()
    headers = {**auth(user), "Idempotency-Key": str(uuid.uuid4())}
    body = {"class_id": class_id, "partner_user_id": partner}
    first = httpx.post(f"{WEB}/v1/enrollments", json=body, headers=headers)
    second = httpx.post(f"{WEB}/v1/enrollments", json=body, headers=headers)
    assert first.status_code == second.status_code == 201 and first.json()["id"] == second.json()["id"]
    assert counters(stand, class_id) == (2, 0)


# --- O6.2 the client of the previous version


def test_stored_requests_of_the_previous_client_work_and_a_request_without_a_partner_takes_one_seat(stand):
    class_id = stand.gym_class(capacity=2)
    users = {name: stand.user() for name in ("first", "second", "third", "fourth")}
    for step in COMPAT["requests"]:
        user = users[step.get("user", "first")]
        body = json.loads(json.dumps(step["body"]).replace("$class", class_id))
        headers = {**auth(user), "Idempotency-Key": str(uuid.uuid4())}
        response = httpx.request(step["method"], WEB + step["path"], json=body, headers=headers)
        assert response.status_code == step["status"], (step["name"], response.text)
        if "problem" in step:
            assert_problem(response, step["status"], step["problem"])
        if "enrollment" in step:
            data = response.json()
            assert set(COMPAT["enrollment_required"]) <= set(data), step["name"]  # nothing of the old contract is lost
            for field, value in step["enrollment"].items():
                assert data[field] == value, (step["name"], field)
            assert data["seats"] == 1 and data["partner_user_id"] is None  # the new fields are additive
    assert counters(stand, class_id) == (2, 0)


def test_rows_written_by_the_previous_version_without_seats_are_read_as_one_seat(stand):
    class_id = stand.gym_class(capacity=2)
    user = stand.user()
    enrollment_id = str(uuid.uuid4())
    stand.db.execute("ALTER TABLE enrollment ALTER COLUMN seats DROP NOT NULL")  # the state of the expand step
    try:
        stand.db.execute(
            """INSERT INTO enrollment (id, user_id, class_id, status, payment, price_kopecks, currency, seats)
               VALUES (%s, %s, %s, 'enrolled', 'membership', 0, 'UAH', NULL)""",
            (enrollment_id, user, class_id),
        )
        stand.db.execute("UPDATE gym_class SET enrolled = 1 WHERE id = %s", (class_id,))
        got = httpx.get(f"{WEB}/v1/enrollments/{enrollment_id}", headers=auth(user))
        assert got.status_code == 200 and got.json()["seats"] == 1
        assert cancel(user, enrollment_id).status_code == 200
        assert counters(stand, class_id) == (0, 0)
    finally:
        stand.db.execute("DELETE FROM enrollment WHERE id = %s", (enrollment_id,))
        stand.db.execute("ALTER TABLE enrollment ALTER COLUMN seats SET NOT NULL")


def test_events_of_the_previous_schema_are_handled_by_the_new_worker(stand):
    """`seat.offered` as it was written before lab 6 (no `seats`, no `schema_version`) still makes a notification."""
    class_id = stand.gym_class(capacity=1)
    user = stand.user()
    event_id = str(uuid.uuid4())
    envelope = {
        "specversion": "1.0", "id": event_id, "source": "/fitclub/web", "type": "seat.offered", "subject": "old-1",
        "time": "2026-12-01T10:00:00Z", "datacontenttype": "application/json", "entityversion": 2,
        "data": {
            "enrollment_id": "old-1", "class_id": class_id, "user_id": user, "offer_expires_at": "2026-12-01T10:15:00Z",
        },
    }  # fmt: skip
    stand.db.execute(
        """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
           VALUES (%s, 'domain-events', 'old-1', 'seat.offered', %s, 2, %s)""",
        (event_id, f"{stand.tag}-old", json.dumps(envelope)),
    )
    import time

    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        row = stand.db.execute("SELECT count(*) FROM notifications WHERE user_id = %s", (user,)).fetchone()
        if row[0]:
            break
        time.sleep(0.3)
    assert row[0] == 1
    stand.db.execute("DELETE FROM processed_messages WHERE event_id = %s", (event_id,))
