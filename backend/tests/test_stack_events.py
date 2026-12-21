"""Lab 4 on the running stand: a long operation, the outbox, the worker, duplicates and quarantine."""

import asyncio
import json
import os
import time
import uuid
from contextlib import asynccontextmanager

import httpx
import psycopg
import pytest
from psycopg.rows import dict_row
from test_stack_enrollments import APP_B, DB, WEB, Stand, assert_problem, auth, enroll, get

from fitclub.jobs import replay, worker
from fitclub.platform import config, db

pytestmark = pytest.mark.stack

SIM = os.environ.get("SIM_URL", "http://localhost:8090")
KAFKA = os.environ.get("STACK_KAFKA", "localhost:9094")


@pytest.fixture
def stand():
    s = Stand()
    yield s
    s.db.execute("DELETE FROM quarantine WHERE envelope #>> '{data,user_id}' LIKE %s", (s.tag + "-%",))
    s.db.execute(
        "DELETE FROM processed_messages WHERE event_id IN (SELECT id FROM outbox WHERE entity_id LIKE %s)",
        (s.tag + "-%",),
    )
    s.close()


def charge(user: str, enrollment_id: str, key: str | None = None, base: str = WEB) -> httpx.Response:
    headers = auth(user) | {"Idempotency-Key": key or str(uuid.uuid4())}
    return httpx.post(f"{base}/v1/enrollments/{enrollment_id}/visits", headers=headers, timeout=15)


def enrolled(stand: Stand, credits: int = 5) -> tuple[str, str, str]:
    """(user, class, enrollment) of a confirmed enrollment paid by the membership."""
    user, class_id = stand.user(credits=credits), stand.gym_class()
    response = enroll(user, class_id)
    assert response.status_code == 201, response.text
    return user, class_id, response.json()["id"]


def wait_final(user: str, operation_id: str, seconds: float = 40) -> dict:
    """Poll like the client does: no more often than the Retry-After of the answer."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        response = get(f"/v1/operations/{operation_id}", user)
        assert response.status_code == 200, response.text
        body = response.json()
        if body["state"] in {"succeeded", "failed"}:
            return body
        assert int(response.headers["retry-after"]) >= 1
        time.sleep(0.5)
    raise AssertionError(f"operation {operation_id} did not finish: {body}")


def effects(key: str) -> list[str]:
    """Effect ids the simulator made for the key (at most one for any key)."""
    return httpx.get(f"{SIM}/effects", params={"key": key}, timeout=10).json()["effects"][key]["ids"]


def credits_of(stand: Stand, user: str) -> int:
    return stand.db.execute("SELECT class_credits FROM membership WHERE member_id = %s", (user,)).fetchone()[0]


def notifications(stand: Stand, user: str, prefix: str = "visit.") -> list[str]:
    """Kinds of the notifications of the user (by default only those of the charge), oldest first."""
    rows = stand.db.execute("SELECT kind FROM notifications WHERE user_id = %s ORDER BY id", (user,)).fetchall()
    return [row[0] for row in rows if row[0].startswith(prefix)]


def outbox_types(stand: Stand, entity: str) -> list[str]:
    rows = stand.db.execute("SELECT type FROM outbox WHERE entity_id = %s ORDER BY seq", (entity,)).fetchall()
    return [row[0] for row in rows]


# --- О4.1 the route of a long operation


def test_charging_answers_202_with_location_and_retry_after_and_writes_the_event_in_the_same_transaction(stand):
    user, _, enrollment = enrolled(stand)
    response = charge(user, enrollment)
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["state"] in {"pending", "running"}
    assert body["version"] == 1
    assert response.headers["location"] == f"/v1/operations/{body['id']}"
    assert int(response.headers["retry-after"]) >= 1
    # the intention and the event exist together
    assert outbox_types(stand, body["id"]) == ["visit.requested"]
    # nothing is charged by the answer itself
    assert credits_of(stand, user) == 5


def test_the_same_key_gives_the_same_operation_and_another_key_is_refused_while_one_is_running(stand):
    user, _, enrollment = enrolled(stand)
    key = str(uuid.uuid4())
    first, second = charge(user, enrollment, key), charge(user, enrollment, key, base=APP_B)
    assert first.status_code == second.status_code == 202
    assert first.json()["id"] == second.json()["id"]
    assert second.headers["idempotency-replayed"] == "true"
    assert_problem(charge(user, enrollment), 409, "visit-already-charged")
    assert (
        stand.db.execute("SELECT count(*) FROM operations WHERE enrollment_id = %s", (enrollment,)).fetchone()[0] == 1
    )


def test_only_the_owner_reads_an_operation(stand):
    user, _, enrollment = enrolled(stand)
    operation = charge(user, enrollment).json()["id"]
    other = stand.user()
    assert_problem(get(f"/v1/operations/{operation}", other), 404, "operation-not-found")
    assert_problem(get("/v1/operations/no-such", user), 404, "operation-not-found")
    assert httpx.get(f"{WEB}/v1/operations/{operation}").status_code == 401


def test_charging_needs_a_confirmed_enrollment_of_the_user_paid_by_the_membership(stand):
    user, class_id, enrollment = enrolled(stand)
    assert_problem(charge(stand.user(), enrollment), 404, "enrollment-not-found")
    single = enroll(stand.user(), stand.gym_class(), payment="single")
    assert single.status_code == 201
    # the user of the single-visit enrollment has no membership problem, the payment is the problem
    owner = stand.db.execute("SELECT user_id FROM enrollment WHERE id = %s", (single.json()["id"],)).fetchone()[0]
    assert_problem(charge(owner, single.json()["id"]), 409, "not-a-membership-enrollment")
    stand.db.execute("UPDATE membership SET class_credits = 0 WHERE member_id = %s", (user,))
    assert_problem(charge(user, enrollment), 409, "membership-not-usable")
    assert_problem(charge(user, enrollment, key="short"), 400, "idempotency-key-invalid")
    no_key = httpx.post(f"{WEB}/v1/enrollments/{enrollment}/visits", headers=auth(user))
    assert_problem(no_key, 400, "idempotency-key-required")


def test_a_cancelled_enrollment_cannot_be_charged(stand):
    user, _, enrollment = enrolled(stand)
    assert httpx.post(f"{WEB}/v1/enrollments/{enrollment}/cancel", headers=auth(user)).status_code == 200
    assert_problem(charge(user, enrollment), 409, "enrollment-not-active")


# --- О4.2 the outbox and the publisher


def test_domain_changes_write_events_and_the_publisher_marks_them_after_the_broker_confirmed(stand):
    user, class_id, enrollment = enrolled(stand)
    waiting = stand.user()
    queued = enroll(waiting, class_id, on_full="waitlist")  # the class has seats: this one is simply enrolled
    assert queued.status_code == 201
    assert outbox_types(stand, enrollment) == ["enrollment.created"]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        row = stand.db.execute(
            "SELECT id, published_at, topic, message_key FROM outbox WHERE entity_id = %s", (enrollment,)
        ).fetchone()
        if row[1] is not None:
            break
        time.sleep(0.2)
    assert row[1] is not None, "the publisher did not publish the event"
    assert row[2] == "domain-events"
    assert row[3] == enrollment  # the key of the message is the id of the entity
    assert _in_broker("domain-events", str(row[0])), "the event is not in the topic"


def test_a_full_class_cancel_and_close_write_offer_release_and_cancel_events(stand):
    class_id = stand.gym_class(capacity=1)
    first, second = stand.user(), stand.user()
    one = enroll(first, class_id).json()["id"]
    two = enroll(second, class_id, on_full="waitlist").json()["id"]
    assert httpx.post(f"{WEB}/v1/enrollments/{one}/cancel", headers=auth(first)).status_code == 200
    assert outbox_types(stand, one) == ["enrollment.created", "seat.released"]
    assert outbox_types(stand, two) == ["enrollment.created", "seat.offered"]
    released = stand.db.execute(
        "SELECT topic FROM outbox WHERE entity_id = %s AND type = 'seat.released'", (one,)
    ).fetchone()
    assert released[0] == "seat-events"
    trainer = stand.user(role="staff")
    stand.db.execute("UPDATE gym_class SET trainer_id = %s WHERE id = %s", (trainer, class_id))
    assert httpx.post(f"{WEB}/v1/classes/{class_id}/close", headers=auth(trainer)).status_code == 200
    event = stand.db.execute(
        "SELECT envelope FROM outbox WHERE entity_id = %s AND type = 'class.cancelled'", (class_id,)
    ).fetchone()[0]
    assert [a["user_id"] for a in event["data"]["affected"]] == [second]


def test_an_event_is_a_cloudevents_message_with_a_stable_id(stand):
    _, _, enrollment = enrolled(stand)
    event = stand.db.execute(
        "SELECT id, envelope, entity_version FROM outbox WHERE entity_id = %s", (enrollment,)
    ).fetchone()
    body = event[1]
    assert body["specversion"] == "1.0"
    assert body["id"] == str(event[0])
    assert body["type"] == "enrollment.created"
    assert body["source"] == "/fitclub/web"
    assert body["subject"] == enrollment
    assert body["datacontenttype"] == "application/json"
    assert body["entityversion"] == event[2] == 1
    assert body["time"].endswith("Z")


def test_two_publishers_never_take_the_same_row(stand):
    """FOR UPDATE SKIP LOCKED: a row locked by one transaction is skipped by the other.

    The rows are marked published, so that the running publisher does not take them while the test holds its locks;
    the predicate of the query differs from the publisher's only in this condition.
    """
    ids = [str(uuid.uuid4()) for _ in range(4)]
    for number, event_id in enumerate(ids):
        stand.db.execute(
            """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope, published_at)
               VALUES (%s, 'domain-events', %s, 'x.test', %s, 1, '{}', now())""",
            (event_id, f"{stand.tag}-k{number}", f"{stand.tag}-k{number}"),
        )
    try:
        first = psycopg.connect(DB)
        second = psycopg.connect(DB)
        take = (
            "SELECT id FROM outbox WHERE entity_id LIKE %s AND published_at IS NOT NULL ORDER BY seq LIMIT 2 "
            "FOR UPDATE SKIP LOCKED"
        )
        one = {row[0] for row in first.execute(take, (stand.tag + "-k%",)).fetchall()}
        two = {row[0] for row in second.execute(take, (stand.tag + "-k%",)).fetchall()}
        assert len(one) == len(two) == 2
        assert not one & two
    finally:
        first.close()
        second.close()


def _in_broker(topic: str, event_id: str, seconds: float = 15) -> bool:
    from aiokafka import AIOKafkaConsumer, TopicPartition

    async def look() -> bool:
        consumer = AIOKafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False)
        await consumer.start()
        try:
            partitions = [TopicPartition(topic, p) for p in range(3)]  # the topics have three partitions
            consumer.assign(partitions)
            end = await consumer.end_offsets(partitions)
            start = {tp: max(0, end[tp] - 2000) for tp in partitions}
            for tp in partitions:
                consumer.seek(tp, start[tp])
            deadline = time.monotonic() + seconds
            while time.monotonic() < deadline:
                batch = await consumer.getmany(timeout_ms=500)
                for records in batch.values():
                    if any(json.loads(r.value).get("id") == event_id for r in records):
                        return True
            return False
        finally:
            await consumer.stop()

    return asyncio.run(look())


# --- О4.3 the end of the chain on the stand: the worker and the simulator


def test_a_charge_goes_through_the_worker_and_the_simulator_once(stand):
    user, _, enrollment = enrolled(stand)
    operation = charge(user, enrollment).json()["id"]
    states = set()
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        states.add(get(f"/v1/operations/{operation}", user).json()["state"])
        if states & {"succeeded", "failed"}:
            break
        time.sleep(0.1)
    final = wait_final(user, operation)
    assert "running" in states  # the state was committed before the wait for the external system
    assert final["version"] == 3  # pending -> running -> final
    if final["state"] == "succeeded":
        assert final["result"]["class_credits_left"] == 4 == credits_of(stand, user)
        assert len(effects(operation)) == 1  # one external effect, found by the key = the id of the operation
        assert notifications(stand, user).count("visit.charged") == 1
        assert "visit.charged" in outbox_types(stand, operation)
    else:  # the simulator refuses a tenth of the visits: a domain answer, not an error
        assert final["reason"] == "абонемент вичерпано"
        assert credits_of(stand, user) == 5
        assert effects(operation) == []
        assert notifications(stand, user) == ["visit.failed"]


# --- О4.3, О4.4, Д4.4 handlers called in this process with a stand-in of the external system


@pytest.fixture
def inprocess(monkeypatch):
    """The handlers of the worker run here, against the real database; the external call is replaced."""

    @asynccontextmanager
    async def connection():
        async with await psycopg.AsyncConnection.connect(DB, autocommit=True, row_factory=dict_row) as conn:
            yield conn

    monkeypatch.setattr(db, "connection", connection)
    monkeypatch.setattr(config, "WORKER_ATTEMPTS", 2)
    monkeypatch.setattr(config, "WORKER_PAUSE_S", 0)
    calls: list[str] = []
    answers: list = []

    async def external(operation_id: str, data: dict) -> dict:
        calls.append(operation_id)
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(worker, "call_external", external)
    return calls, answers


def prepared(stand: Stand) -> tuple[str, str, dict]:
    """A pending operation written without the API, so that the live worker does not see it."""
    user, class_id, enrollment = enrolled(stand)
    operation = f"{stand.tag}-op{uuid.uuid4().hex[:6]}"
    stand.db.execute(
        "INSERT INTO operations (id, user_id, kind, enrollment_id) VALUES (%s, %s, 'visit-charge', %s)",
        (operation, user, enrollment),
    )
    event = {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "type": "visit.requested",
        "subject": operation,
        "data": {"operation_id": operation, "enrollment_id": enrollment, "class_id": class_id, "user_id": user},
    }
    return user, operation, event


def deliver(event: dict) -> None:
    record = type("Record", (), {"value": json.dumps(event).encode(), "headers": []})()
    asyncio.run(worker.handle(record))


ACCEPTED = {"status": "accepted", "effect_id": "e-1", "order_id": "o-1"}


def test_a_message_delivered_twice_takes_effect_once(stand, inprocess):
    calls, answers = inprocess
    user, operation, event = prepared(stand)
    answers.append(ACCEPTED)
    deliver(event)
    deliver(event)  # the broker delivered it again
    assert calls == [operation]  # the second delivery did not even call the external system
    assert credits_of(stand, user) == 4
    assert notifications(stand, user) == ["visit.charged"]
    assert (
        stand.db.execute(
            "SELECT count(*) FROM processed_messages WHERE handler = 'worker' AND event_id = %s", (event["id"],)
        ).fetchone()[0]
        == 1
    )
    assert stand.db.execute("SELECT state, version FROM operations WHERE id = %s", (operation,)).fetchone() == (
        "succeeded",
        3,
    )


def test_the_mark_is_a_pair_of_handler_and_event_not_a_global_flag(stand, inprocess):
    _, answers = inprocess
    user, operation, event = prepared(stand)
    stand.db.execute(
        "INSERT INTO processed_messages (handler, event_id) VALUES ('another-handler', %s)", (event["id"],)
    )
    answers.append(ACCEPTED)
    deliver(event)
    assert credits_of(stand, user) == 4  # a mark of another handler does not stop this one


def test_a_crash_after_the_external_call_repeats_it_with_the_same_key_and_commits_once(stand, inprocess, monkeypatch):
    calls, answers = inprocess
    user, operation, event = prepared(stand)
    answers.extend([ACCEPTED, ACCEPTED])  # the simulator answers a repeated key with the stored result
    real_finish = worker.finish

    async def dies(conn, event, answer):
        raise RuntimeError("the process died before the commit")

    monkeypatch.setattr(worker, "finish", dies)
    deliver(event)  # two attempts, both end before the commit, then quarantine
    assert credits_of(stand, user) == 5
    assert stand.db.execute("SELECT state, reason FROM operations WHERE id = %s", (operation,)).fetchone() == (
        "failed",
        "external-unavailable",
    )
    monkeypatch.setattr(worker, "finish", real_finish)
    answers.append(ACCEPTED)
    deliver(event)  # the same event comes again (restart or replay)
    assert set(calls) == {operation}  # always the same key
    assert credits_of(stand, user) == 4
    assert notifications(stand, user).count("visit.charged") == 1


def test_a_refusal_by_the_domain_rule_fails_the_operation_without_a_charge(stand, inprocess):
    _, answers = inprocess
    user, operation, event = prepared(stand)
    answers.append({"status": "rejected", "reason": "абонемент вичерпано"})
    deliver(event)
    assert stand.db.execute("SELECT state, reason FROM operations WHERE id = %s", (operation,)).fetchone() == (
        "failed",
        "абонемент вичерпано",
    )
    assert credits_of(stand, user) == 5
    assert notifications(stand, user) == ["visit.failed"]
    assert "visit.charged" not in outbox_types(stand, operation)
    assert stand.db.execute("SELECT count(*) FROM quarantine WHERE event_id = %s", (event["id"],)).fetchone()[0] == 0


def test_an_unavailable_system_is_tried_again_then_the_event_goes_to_quarantine_and_back_with_the_same_id(
    stand, inprocess
):
    calls, answers = inprocess
    user, operation, event = prepared(stand)
    answers.extend([worker.Unavailable("HTTP 503"), worker.Unavailable("HTTP 503")])
    deliver(event)
    assert len(calls) == 2  # WORKER_ATTEMPTS, the pause between them is zero here
    row = stand.db.execute(
        "SELECT reason, attempts, replayed_at FROM quarantine WHERE event_id = %s", (event["id"],)
    ).fetchone()
    assert row[0].startswith("Unavailable") and row[1] == 2 and row[2] is None
    assert stand.db.execute("SELECT state, reason FROM operations WHERE id = %s", (operation,)).fetchone() == (
        "failed",
        "external-unavailable",
    )
    dead = stand.db.execute("SELECT topic, envelope FROM outbox WHERE entity_id = %s", (event["id"],)).fetchone()
    assert dead[0] == "domain-events.dlq" and dead[1]["data"]["event"]["id"] == event["id"]

    # the system is back: the event is replayed with its own id and now takes effect
    async def again() -> int:
        async with await psycopg.AsyncConnection.connect(DB, row_factory=dict_row) as conn:
            return await replay.replay_in(conn, [event["id"]])

    assert asyncio.run(again()) == 1
    republished = stand.db.execute(
        "SELECT id, topic, type FROM outbox WHERE id = %s AND topic = 'domain-events'", (event["id"],)
    ).fetchone()
    assert str(republished[0]) == event["id"] and republished[2] == "visit.requested"
    answers.append(ACCEPTED)
    deliver(event)
    assert credits_of(stand, user) == 4
    assert stand.db.execute("SELECT state FROM operations WHERE id = %s", (operation,)).fetchone()[0] == "succeeded"
    stand.db.execute("DELETE FROM outbox WHERE id = %s", (event["id"],))


def test_a_message_that_is_not_an_event_goes_to_quarantine(stand, inprocess):
    record = type("Record", (), {"value": b"{not json", "headers": []})()
    asyncio.run(worker.handle(record))
    row = stand.db.execute("SELECT reason, envelope FROM quarantine ORDER BY quarantined_at DESC LIMIT 1").fetchone()
    assert row[0] == "not a CloudEvents message"
    stand.db.execute("DELETE FROM quarantine WHERE reason = 'not a CloudEvents message'")
    stand.db.execute(
        "DELETE FROM outbox WHERE topic = 'domain-events.dlq' AND envelope #>> '{data,reason}' = %s",
        ("not a CloudEvents message",),
    )


def test_the_unavailable_simulator_does_not_lose_the_operation_end_to_end(stand):
    """The worker retries after a pause: a short outage of the simulator ends with a charge or a final refusal."""
    user, _, enrollment = enrolled(stand)
    assert httpx.post(f"{SIM}/admin/unavailable", params={"seconds": 3}, timeout=5).status_code == 200
    operation = charge(user, enrollment).json()["id"]
    final = wait_final(user, operation, seconds=60)
    assert final["state"] in {"succeeded", "failed"}
    assert len(effects(operation)) <= 1
    if final["state"] == "succeeded":
        assert len(effects(operation)) == 1
        assert credits_of(stand, user) == 4


def test_a_confirmed_enrollment_makes_one_notification(stand):
    user, _, _ = enrolled(stand)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline and not notifications(stand, user, "enrollment."):
        time.sleep(0.2)
    assert notifications(stand, user, "enrollment.") == ["enrollment.confirmed"]
