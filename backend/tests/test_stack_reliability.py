"""Lab 2 on the running stand: concurrent requests, idempotency keys, offers, conditional changes."""

import asyncio
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pytest
from psycopg.rows import dict_row
from test_stack_enrollments import APP_A, APP_B, DB, WEB, Stand, assert_problem, enroll, failing_insert, get

from fitclub.platform import idempotency
from fitclub.web import seats

pytestmark = pytest.mark.stack


@pytest.fixture
def stand():
    s = Stand()
    yield s
    s.close()


def post(user: str, key: str | None, body: dict, base: str = WEB) -> httpx.Response:
    headers = {"X-User-Id": user} | ({"Idempotency-Key": key} if key is not None else {})
    return httpx.post(f"{base}/v1/enrollments", json=body, headers=headers, timeout=15)


def cancel(user: str, enrollment_id: str, base: str = WEB) -> httpx.Response:
    return httpx.post(f"{base}/v1/enrollments/{enrollment_id}/cancel", headers={"X-User-Id": user}, timeout=15)


def accept(user: str, enrollment_id: str, if_match: str | None, base: str = WEB) -> httpx.Response:
    headers = {"X-User-Id": user} | ({"If-Match": if_match} if if_match is not None else {})
    return httpx.post(f"{base}/v1/enrollments/{enrollment_id}/accept", headers=headers, timeout=15)


def patch(user: str, enrollment_id: str, if_match: str | None, body: dict) -> httpx.Response:
    headers = {"X-User-Id": user} | ({"If-Match": if_match} if if_match is not None else {})
    return httpx.patch(f"{WEB}/v1/enrollments/{enrollment_id}", json=body, headers=headers, timeout=15)


def counters(stand: Stand, class_id: str) -> tuple[int, int]:
    return stand.db.execute("SELECT enrolled, offered FROM gym_class WHERE id = %s", (class_id,)).fetchone()


def statuses(stand: Stand, class_id: str) -> Counter:
    rows = stand.db.execute("SELECT status FROM enrollment WHERE class_id = %s", (class_id,)).fetchall()
    return Counter(row[0] for row in rows)


def together(calls):
    barrier = threading.Barrier(len(calls))

    def run(call):
        barrier.wait()
        return call()

    with ThreadPoolExecutor(len(calls)) as pool:
        return list(pool.map(run, calls))


def on_database(work):
    async def main():
        async with await psycopg.AsyncConnection.connect(DB, autocommit=True, row_factory=dict_row) as conn:
            return await work(conn)

    return asyncio.run(main())


# --- О2.1 the invariant under concurrent requests


@pytest.mark.parametrize(("capacity", "requests"), [(1, 20), (5, 40)])
def test_concurrent_enrollments_through_both_instances_do_not_exceed_the_seats(stand, capacity, requests):
    class_id = stand.gym_class(capacity=capacity)
    users = [stand.user() for _ in range(requests)]
    calls = [
        lambda u=u, b=b: enroll(u, class_id, base=b) for u, b in zip(users, [APP_A, APP_B] * requests, strict=False)
    ]
    answers = together(calls)
    assert Counter(r.status_code for r in answers) == {201: capacity, 409: requests - capacity}
    assert stand.state(class_id) == (capacity, capacity)


# --- О2.2 idempotency


def test_no_key_is_a_400_and_nothing_happens(stand):
    class_id = stand.gym_class()
    assert_problem(post(stand.user(), None, {"class_id": class_id}), 400, "idempotency-key-required")
    assert stand.state(class_id) == (0, 0)


def test_a_repeat_with_the_same_key_gets_the_same_answer_from_the_other_instance(stand):
    user, class_id, key = stand.user(), stand.gym_class(), str(uuid.uuid4())
    first = post(user, key, {"class_id": class_id}, base=APP_A)
    again = post(user, key, {"class_id": class_id}, base=APP_B)
    assert first.status_code == again.status_code == 201
    assert again.json() == first.json()
    assert again.headers["location"] == first.headers["location"]
    assert again.headers["etag"] == first.headers["etag"] == '"1"'
    assert "idempotency-replayed" not in first.headers
    assert again.headers["idempotency-replayed"] == "true"
    assert stand.state(class_id) == (1, 1)


def test_the_same_key_with_another_body_is_a_422(stand):
    user, first_class, other_class, key = stand.user(), stand.gym_class(), stand.gym_class(), str(uuid.uuid4())
    assert post(user, key, {"class_id": first_class}).status_code == 201
    assert_problem(post(user, key, {"class_id": other_class}), 422, "idempotency-key-reused")
    assert stand.state(other_class) == (0, 0)


def test_reordered_fields_are_the_same_body(stand):
    user, class_id, key = stand.user(), stand.gym_class(), str(uuid.uuid4())
    assert post(user, key, {"class_id": class_id, "payment": "single"}).status_code == 201
    again = post(user, key, {"payment": "single", "on_full": "reject", "class_id": class_id})
    assert again.status_code == 201
    assert again.headers["idempotency-replayed"] == "true"


def test_keys_of_different_users_are_independent(stand):
    class_id, key = stand.gym_class(), str(uuid.uuid4())
    first, second = post(stand.user(), key, {"class_id": class_id}), post(stand.user(), key, {"class_id": class_id})
    assert first.status_code == second.status_code == 201
    assert first.json()["id"] != second.json()["id"]


def test_a_key_that_is_still_being_processed_is_a_409(stand):
    user, class_id, key = stand.user(), stand.gym_class(), str(uuid.uuid4())
    body = {"class_id": class_id}
    with psycopg.connect(DB) as blocker, ThreadPoolExecutor(1) as pool:
        blocker.execute("SELECT 1 FROM gym_class WHERE id = %s FOR UPDATE", (class_id,))
        first = pool.submit(post, user, key, body, APP_A)
        time.sleep(0.6)  # the first request now holds the key and waits for the class
        second = post(user, key, body, base=APP_B)
        blocker.rollback()
        first = first.result()
    assert_problem(second, 409, "idempotency-key-in-progress")
    assert second.headers["retry-after"] == "1"
    assert first.status_code == 201
    assert post(user, key, body, base=APP_B).json() == first.json()
    assert stand.state(class_id) == (1, 1)


def test_a_refusal_by_a_domain_rule_is_replayed_even_when_a_seat_became_free(stand):
    class_id = stand.gym_class(capacity=1)
    holder = stand.user()
    taken = enroll(holder, class_id).json()
    user, key = stand.user(), str(uuid.uuid4())
    refused = post(user, key, {"class_id": class_id})
    assert_problem(refused, 409, "class-full")
    assert cancel(holder, taken["id"]).status_code == 200
    again = post(user, key, {"class_id": class_id})
    assert again.status_code == 409
    assert again.json() == refused.json()
    assert again.headers["content-type"] == "application/problem+json"
    assert post(user, str(uuid.uuid4()), {"class_id": class_id}).status_code == 201


def test_a_failed_transaction_does_not_keep_the_key(stand):
    user, class_id, key = stand.user(), stand.gym_class(), str(uuid.uuid4())
    with failing_insert(stand, user, deferred=True):
        assert_problem(post(user, key, {"class_id": class_id}), 500, "internal-error")
    retry = post(user, key, {"class_id": class_id})
    assert retry.status_code == 201
    assert "idempotency-replayed" not in retry.headers


def test_an_expired_key_runs_the_operation_again(stand):
    user, class_id, key = stand.user(), stand.gym_class(), str(uuid.uuid4())
    assert_problem(post(user, key, {"class_id": "no-such-class"}), 404, "class-not-found")
    stand.db.execute("UPDATE idempotency_key SET expires_at = now() - interval '1 second' WHERE user_id = %s", (user,))
    assert post(user, key, {"class_id": class_id}).status_code == 201


def test_expired_keys_are_removed_in_batches_and_live_ones_stay(stand):
    user = stand.user()
    stand.db.execute(
        """INSERT INTO idempotency_key
           SELECT %s, 'test', 'expired-key-' || n, '-', 'completed', 201, '{}', '{}', now(), now() - interval '1 hour'
             FROM generate_series(1, 1234) n""",
        (user,),
    )
    stand.db.execute(
        """INSERT INTO idempotency_key
           VALUES (%s, 'test', 'a-live-key', '-', 'completed', 201, '{}', '{}', now(), 'infinity')""",
        (user,),
    )
    on_database(lambda conn: idempotency.purge(conn, batch=500))
    left = stand.db.execute("SELECT key FROM idempotency_key WHERE user_id = %s", (user,)).fetchall()
    assert left == [("a-live-key",)]


# --- Д2.3 a freed seat goes to exactly one person, the first in the queue


def queue_of(stand: Stand, capacity: int, waiting: int):
    """A full class with a queue: (class_id, [(user, enrollment_id)] enrolled, the same for waiting)."""
    class_id = stand.gym_class(capacity=capacity)
    people = []
    for _ in range(capacity + waiting):
        user = stand.user()
        response = enroll(user, class_id, on_full="waitlist")
        assert response.status_code == 201
        people.append((user, response.json()["id"]))
    return class_id, people[:capacity], people[capacity:]


def status_of(user: str, enrollment_id: str) -> str:
    return get(f"/v1/enrollments/{enrollment_id}", user).json()["status"]


def test_cancelling_offers_the_seat_to_the_first_in_the_queue_for_15_minutes(stand):
    class_id, [holder], [first, second] = queue_of(stand, capacity=1, waiting=2)
    before = datetime.now(UTC)
    assert cancel(*holder).json()["status"] == "cancelled"
    offered = get(f"/v1/enrollments/{first[1]}", first[0]).json()
    assert offered["status"] == "offered"
    left = datetime.fromisoformat(offered["offer_expires_at"]) - before
    assert timedelta(minutes=14, seconds=50) < left < timedelta(minutes=15, seconds=10)
    assert status_of(*second) == "waiting"
    assert counters(stand, class_id) == (0, 1)
    assert_problem(enroll(stand.user(), class_id), 409, "class-full")


def test_simultaneous_cancellations_offer_each_seat_once_and_in_queue_order(stand):
    class_id, holders, waiting = queue_of(stand, capacity=5, waiting=10)
    calls = [lambda h=h, b=b: cancel(*h, base=b) for h in holders for b in (APP_A, APP_B)]
    assert {r.status_code for r in together(calls)} == {200}
    assert counters(stand, class_id) == (0, 5)
    assert [status_of(*p) for p in waiting] == ["offered"] * 5 + ["waiting"] * 5


def test_cancelling_an_offer_passes_it_to_the_next(stand):
    class_id, [holder], [first, second] = queue_of(stand, capacity=1, waiting=2)
    cancel(*holder)
    assert cancel(*first).status_code == 200
    assert status_of(*second) == "offered"
    assert counters(stand, class_id) == (0, 1)


def test_cancelling_a_place_in_the_queue_frees_nothing(stand):
    class_id, [_], [first, second] = queue_of(stand, capacity=1, waiting=2)
    assert cancel(*first).status_code == 200
    assert status_of(*second) == "waiting"
    assert counters(stand, class_id) == (1, 0)


def test_an_expired_offer_is_closed_and_the_seat_goes_to_the_next(stand):
    class_id, [holder], [first, second] = queue_of(stand, capacity=1, waiting=2)
    cancel(*holder)
    stand.db.execute("UPDATE enrollment SET offer_expires_at = now() - interval '1 second' WHERE id = %s", (first[1],))
    on_database(seats.expire_offers)  # the instances may get there first; the result is the same
    deadline = time.monotonic() + 5
    while status_of(*second) != "offered" and time.monotonic() < deadline:
        time.sleep(0.2)
    assert (status_of(*first), status_of(*second)) == ("expired", "offered")
    assert counters(stand, class_id) == (0, 1)
    assert_problem(cancel(*first), 409, "enrollment-not-active")


# --- Д2.5 cancelling again


def test_a_repeated_cancellation_returns_the_same_state_and_frees_nothing_more(stand):
    class_id, holders, waiting = queue_of(stand, capacity=2, waiting=2)
    first = cancel(*holders[0])
    again = cancel(*holders[0])
    assert first.status_code == again.status_code == 200
    assert again.json() == first.json()
    assert again.headers["etag"] == first.headers["etag"] == '"2"'
    assert counters(stand, class_id) == (1, 1)
    assert statuses(stand, class_id) == {"cancelled": 1, "enrolled": 1, "offered": 1, "waiting": 1}


def test_somebody_elses_enrollment_cannot_be_cancelled(stand):
    class_id, [(owner, enrollment_id)], _ = queue_of(stand, capacity=1, waiting=0)
    assert_problem(cancel(stand.user(), enrollment_id), 404, "enrollment-not-found")
    assert status_of(owner, enrollment_id) == "enrolled"


# --- Д2.4 conditional changes


def offer(stand: Stand) -> tuple[str, str, str, str]:
    """(class_id, user, enrollment_id, ETag) of a fresh offer."""
    class_id, [holder], [(user, enrollment_id)] = queue_of(stand, capacity=1, waiting=1)
    cancel(*holder)
    return class_id, user, enrollment_id, get(f"/v1/enrollments/{enrollment_id}", user).headers["etag"]


def test_accepting_without_if_match_is_a_428(stand):
    class_id, user, enrollment_id, _ = offer(stand)
    assert_problem(accept(user, enrollment_id, None), 428, "precondition-required")
    assert counters(stand, class_id) == (0, 1)


def test_accepting_with_a_stale_version_is_a_412(stand):
    class_id, user, enrollment_id, _ = offer(stand)
    assert_problem(accept(user, enrollment_id, '"1"'), 412, "version-mismatch")
    assert counters(stand, class_id) == (0, 1)


def test_accepting_with_the_current_version_takes_the_seat(stand):
    class_id, user, enrollment_id, tag = offer(stand)
    response = accept(user, enrollment_id, tag)
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "enrolled"
    assert response.json()["offer_expires_at"] is None
    assert response.headers["etag"] == '"3"'
    assert counters(stand, class_id) == (1, 0)


def test_of_two_simultaneous_accepts_with_one_etag_only_one_succeeds(stand):
    class_id, user, enrollment_id, tag = offer(stand)
    answers = together([lambda b=b: accept(user, enrollment_id, tag, base=b) for b in (APP_A, APP_B)])
    assert sorted(r.status_code for r in answers) == [200, 412]
    assert counters(stand, class_id) == (1, 0)


def test_accepting_after_the_deadline_is_a_409(stand):
    _, user, enrollment_id, tag = offer(stand)
    stand.db.execute(
        "UPDATE enrollment SET offer_expires_at = now() - interval '1 second' WHERE id = %s", (enrollment_id,)
    )
    response = accept(user, enrollment_id, tag)
    # the periodic sweep may have closed the offer a moment earlier, which changes the version
    assert response.status_code in (409, 412), response.text
    assert status_of(user, enrollment_id) in ("offered", "expired")


def test_there_is_nothing_to_accept_while_waiting(stand):
    _, [_], [(user, enrollment_id)] = queue_of(stand, capacity=1, waiting=1)
    assert_problem(accept(user, enrollment_id, '"1"'), 409, "no-open-offer")


def test_a_note_is_changed_only_with_the_current_etag(stand):
    user = stand.user()
    created = enroll(user, stand.gym_class())
    enrollment_id = created.json()["id"]
    note = {"note": "Прийду пізніше"}
    assert_problem(patch(user, enrollment_id, None, note), 428, "precondition-required")
    changed = patch(user, enrollment_id, created.headers["etag"], note)
    assert changed.status_code == 200
    assert (changed.json()["note"], changed.json()["version"], changed.headers["etag"]) == ("Прийду пізніше", 2, '"2"')
    assert_problem(patch(user, enrollment_id, created.headers["etag"], {"note": "інша"}), 412, "version-mismatch")
    assert get(f"/v1/enrollments/{enrollment_id}", user).json()["note"] == "Прийду пізніше"


@pytest.mark.parametrize("body", [{"status": "enrolled"}, {"note": "x", "version": 9}, {"note": "x", "user_id": "u"}])
def test_owner_state_and_version_cannot_be_patched(stand, body):
    user = stand.user()
    created = enroll(user, stand.gym_class())
    assert_problem(patch(user, created.json()["id"], '"1"', body), 422, "invalid-request")


def test_somebody_elses_enrollment_cannot_be_patched(stand):
    created = enroll(stand.user(), stand.gym_class())
    assert_problem(patch(stand.user(), created.json()["id"], '"1"', {"note": "x"}), 404, "enrollment-not-found")


# --- Д2.1 the shared rate limit


def test_the_limit_of_changing_requests_is_shared_by_both_instances(stand):
    user = stand.user()
    with httpx.Client(headers={"X-User-Id": user}, timeout=15) as client:
        codes = [client.post(f"{(APP_A, APP_B)[n % 2]}/v1/enrollments/nothing/cancel").status_code for n in range(120)]
        assert codes == [404] * 120
        for base in (APP_A, APP_B):
            refused = client.post(f"{base}/v1/enrollments/nothing/cancel")
            assert_problem(refused, 429, "too-many-requests")
            assert 1 <= int(refused.headers["retry-after"]) <= 60
        assert client.get(f"{WEB}/v1/enrollments").status_code == 200  # reading is not limited
    assert enroll(stand.user(), stand.gym_class()).status_code == 201  # and other users are not either


# --- Д2.6 resource limits


def test_a_statement_that_waits_too_long_is_a_503_and_the_retry_succeeds(stand):
    user, class_id, key = stand.user(), stand.gym_class(), str(uuid.uuid4())
    with psycopg.connect(DB) as blocker:
        blocker.execute("SELECT 1 FROM gym_class WHERE id = %s FOR UPDATE", (class_id,))
        started = time.monotonic()
        refused = post(user, key, {"class_id": class_id}, base=APP_A)
        waited = time.monotonic() - started
        blocker.rollback()
    assert_problem(refused, 503, "database-timeout")
    assert refused.headers["retry-after"] == "1"
    assert 1.5 < waited < 4.5
    assert stand.state(class_id) == (0, 0)
    assert post(user, key, {"class_id": class_id}, base=APP_B).status_code == 201


def test_offers_and_classes_agree_about_reserved_seats(stand):
    class_id, user, enrollment_id, tag = offer(stand)
    body = httpx.get(f"{WEB}/v1/classes/{class_id}").json()
    assert (body["enrolled"], body["free_seats"], body["waiting"]) == (0, 0, 0)
    assert accept(user, enrollment_id, tag).status_code == 200
    assert httpx.get(f"{WEB}/v1/classes/{class_id}").json()["enrolled"] == 1
