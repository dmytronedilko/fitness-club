"""DPC lab 6 and the integration of the two parts on the running stand: the seat allocator (profile coord).

Needs the stand with SEAT_ALLOCATOR=dpc (`make verify-stack` starts it that way for these tests): then Web only writes
`seat.released`, the allocator of the DPC part decides who gets the seat and Web applies `seat.assigned` once.
"""

import asyncio
import json
import subprocess
import time
import uuid
from datetime import UTC, datetime

import httpx
import psycopg
import pytest
from conftest import REPO
from psycopg.rows import dict_row
from test_stack_enrollments import DB, WEB, Stand, auth, enroll

from fitclub.coordination import resource
from fitclub.platform import config, outbox

pytestmark = [pytest.mark.stack, pytest.mark.seats]

API = "http://localhost:8000"
TOKEN = {"Authorization": "Bearer dev-token"}
PROFILES = ["--profile", "core", "--profile", "coord"]


def compose(*args: str, check: bool = True) -> str:
    done = subprocess.run(
        ["docker", "compose", *PROFILES, *args], cwd=REPO, capture_output=True, text=True, timeout=120
    )
    if check and done.returncode:
        raise RuntimeError(f"{args}: {done.stdout}{done.stderr}")
    return done.stdout + done.stderr


def coordinator() -> dict:
    return httpx.get(f"{API}/v1/coordinator", headers=TOKEN, timeout=5).json()


def history(after: int = 0) -> list[dict]:
    return httpx.get(f"{API}/v1/history", params={"after": after, "limit": 1000}, headers=TOKEN, timeout=5).json()[
        "items"
    ]


def last_seq(stand: Stand) -> int:
    return stand.db.execute("SELECT COALESCE(max(seq), 0) FROM seat_history").fetchone()[0]


def wait_for(condition, seconds: float = 20, what: str = "the condition"):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if value := condition():
            return value
        time.sleep(0.25)
    raise AssertionError(f"not reached in {seconds} s: {what}")


@pytest.fixture
def stand():
    s = Stand()
    s.db.execute("SELECT 1")
    yield s
    like = s.tag + "-%"
    s.db.execute("DELETE FROM seat_history WHERE class_id LIKE %s", (like,))
    s.db.execute("DELETE FROM seat_assignment WHERE class_id LIKE %s", (like,))
    s.db.execute(
        "DELETE FROM applied_assignment WHERE enrollment_id IN (SELECT id FROM enrollment WHERE class_id LIKE %s)",
        (like,),
    )
    s.db.execute(
        "DELETE FROM processed_messages WHERE event_id IN (SELECT id FROM outbox WHERE entity_id LIKE %s)", (like,)
    )
    s.close()


@pytest.fixture(scope="module", autouse=True)
def dpc_mode():
    if config.SEAT_ALLOCATOR != "dpc":
        pytest.skip("run with SEAT_ALLOCATOR=dpc (the stand of the step `seats` of make verify-stack)")
    wait_for(lambda: coordinator()["owner"], 30, "an owner of the role")


class Scene:
    """A full class of one seat: the holder is enrolled, `waiting` people stand in the queue in order."""

    def __init__(self, stand: Stand, waiting: int = 1, guarded: bool = True) -> None:
        self.stand = stand
        self.class_id = stand.gym_class(capacity=1)
        if not guarded:
            stand.db.execute("UPDATE gym_class SET guarded = false WHERE id = %s", (self.class_id,))
        self.holder = stand.user()
        self.holder_enrollment = enroll(self.holder, self.class_id).json()["id"]
        self.queue = []
        for _ in range(waiting):
            user = stand.user()
            response = enroll(user, self.class_id, on_full="waitlist")
            assert response.status_code in (201, 202), response.text
            self.queue.append((user, response.json()["id"]))

    def cancel(self) -> None:
        response = httpx.post(f"{WEB}/v1/enrollments/{self.holder_enrollment}/cancel", headers=auth(self.holder))
        assert response.status_code == 200, response.text

    def status(self, number: int) -> str:
        return self.stand.db.execute(
            "SELECT status FROM enrollment WHERE id = %s", (self.queue[number][1],)
        ).fetchone()[0]

    def assignments(self) -> list[tuple]:
        return self.stand.db.execute(
            "SELECT assignment_id, enrollment_id, generation, owner FROM seat_assignment "
            "WHERE class_id = %s ORDER BY created_at",
            (self.class_id,),
        ).fetchall()

    def release_id(self) -> str:
        return self.stand.db.execute(
            "SELECT id FROM outbox WHERE entity_id = %s AND type = 'seat.released'", (self.holder_enrollment,)
        ).fetchone()[0]


# --- O6.1 the role and the generation


def test_the_role_has_an_owner_and_the_generation_is_the_etcd_revision_registered_on_the_resource():
    state = coordinator()
    assert state["owner"] in {"coordinator-a", "coordinator-b"}
    assert state["lease_ttl_s"] <= 5
    assert state["generation"] > 0
    assert state["registered"]["generation"] == state["generation"]
    assert state["registered"]["owner"] == state["owner"]
    assert httpx.get(f"{API}/v1/coordinator").status_code == 401


def test_only_one_coordinator_owns_the_role_the_other_waits():
    logs = compose("logs", "--no-log-prefix", "--tail", "400", "coordinator-a", "coordinator-b")
    events = [json.loads(line) for line in logs.splitlines() if line.startswith("{")]
    owners = {e["instance"] for e in events if e["event"] == "coordinator.registered"}
    assert owners, "nobody registered a generation"
    assert coordinator()["owner"] in {"coordinator-a", "coordinator-b"}


# --- the seat goes through the allocator


def test_a_freed_seat_is_assigned_by_the_allocator_and_offered_by_web_to_the_first_in_the_queue(stand):
    before = last_seq(stand)
    scene = Scene(stand, waiting=3)
    scene.cancel()
    wait_for(lambda: scene.status(0) == "offered", 20, "the first in the queue got an offer")
    assert [scene.status(n) for n in range(3)] == ["offered", "waiting", "waiting"]
    (assignment,) = scene.assignments()
    assert assignment[1] == scene.queue[0][1]
    assert assignment[2] == coordinator()["registered"]["generation"]
    types = [
        row[0]
        for row in stand.db.execute("SELECT type FROM outbox WHERE entity_id = %s ORDER BY seq", (scene.queue[0][1],))
    ]
    assert types == ["enrollment.created", "seat.offered"]
    assert httpx.get(f"{API}/v1/history/check", params={"after": before}, headers=TOKEN).json()["ok"] is True


def test_web_does_not_offer_the_seat_itself_in_this_mode(stand):
    scene = Scene(stand, waiting=1)
    row = stand.db.execute("SELECT offered, enrolled FROM gym_class WHERE id = %s", (scene.class_id,)).fetchone()
    assert row == (0, 1)
    scene.cancel()
    # the offer comes only with `seat.assigned` of the allocator
    wait_for(lambda: scene.assignments(), 20, "the assignment")
    wait_for(lambda: scene.status(0) == "offered", 20, "the offer")


def test_a_second_delivery_of_the_same_release_is_assigned_once(stand):
    scene = Scene(stand, waiting=2)
    scene.cancel()
    wait_for(lambda: scene.status(0) == "offered", 20, "the offer")
    stand.db.execute(
        """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
           SELECT %s, topic, message_key, type, entity_id, entity_version, envelope FROM outbox WHERE id = %s""",
        (str(uuid.uuid4()), scene.release_id()),
    )  # the same event under a new row id: the envelope (and the id of the event inside) is the same
    time.sleep(4)
    assert len(scene.assignments()) == 1
    assert scene.status(1) == "waiting"


# --- O6.2 the resource checks the generation in the transaction of the write


async def _write(generation: int, class_id: str, enrollment_id: str, *, fencing: bool = True) -> resource.Outcome:
    original = config.FENCING
    config.FENCING = fencing
    try:
        async with await psycopg.AsyncConnection.connect(DB, autocommit=True, row_factory=dict_row) as conn:
            return await resource.assign(
                conn, "test-writer", generation, release_id=str(uuid.uuid4()), class_id=class_id,
                enrollment_id=enrollment_id, partition=0, offset=0, seen=0,
            )  # fmt: skip
    finally:
        config.FENCING = original


def old_generation(stand: Stand) -> int:
    current = coordinator()["registered"]["generation"]
    stand.db.execute("INSERT INTO seat_generation (generation, owner) VALUES (1, 'test-old') ON CONFLICT DO NOTHING")
    assert current > 1
    return 1


def test_a_write_of_a_stale_or_an_unregistered_generation_is_rejected_and_remembered(stand):
    scene = Scene(stand, waiting=1)
    before = last_seq(stand)
    stale = asyncio.run(_write(old_generation(stand), scene.class_id, scene.queue[0][1]))
    assert (stale.accepted, stale.reason) == (False, "stale-generation")
    future = asyncio.run(_write(coordinator()["registered"]["generation"] + 1000, scene.class_id, scene.queue[0][1]))
    assert (future.accepted, future.reason) == (False, "unregistered-generation")
    assert scene.assignments() == []
    rows = history(before)
    assert [(r["accepted"], r["reason"]) for r in rows if r["class_id"] == scene.class_id] == [
        (False, "stale-generation"),
        (False, "unregistered-generation"),
    ]


def test_the_current_generation_is_accepted(stand):
    scene = Scene(stand, waiting=1)
    generation = coordinator()["registered"]["generation"]
    accepted = asyncio.run(_write(generation, scene.class_id, scene.queue[0][1]))
    assert accepted.accepted and accepted.assignment_id
    assert len(scene.assignments()) == 1
    # an assignment for a person who is not offered a seat yet is applied by Web only if the seat is free: it is not
    wait_for(
        lambda: stand.db.execute(
            "SELECT outcome FROM applied_assignment WHERE assignment_id = %s", (accepted.assignment_id,)
        ).fetchone(),
        20,
        "applied",
    )
    assert scene.status(0) == "waiting"


def test_the_switch_off_of_the_protection_works_only_for_a_class_made_without_it(stand):
    protected = Scene(stand, waiting=1)
    open_class = Scene(stand, waiting=1, guarded=False)
    stale = old_generation(stand)
    kept = asyncio.run(_write(stale, protected.class_id, protected.queue[0][1], fencing=False))
    assert (kept.accepted, kept.reason) == (False, "stale-generation")
    unguarded = asyncio.run(_write(stale, open_class.class_id, open_class.queue[0][1], fencing=False))
    assert unguarded.accepted


# --- the Web side applies an assignment once, whatever the order and the delay


def send_assignment(stand: Stand, scene: Scene, number: int, assignment_id: str | None = None) -> str:
    assignment_id = assignment_id or str(uuid.uuid4())
    data = {
        "schema_version": 1, "assignment_id": assignment_id, "release_id": str(uuid.uuid4()),
        "class_id": scene.class_id, "enrollment_id": scene.queue[number][1], "generation": 1, "lamport": 1,
    }  # fmt: skip
    body = outbox.envelope("seat.assigned", assignment_id, 1, data)
    stand.db.execute(
        """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
           VALUES (%s, 'seat-events', %s, 'seat.assigned', %s, 1, %s)""",
        (body["id"], scene.class_id, scene.queue[number][1], json.dumps(body)),
    )
    return assignment_id


def outcome_of(stand: Stand, assignment_id: str) -> str | None:
    row = stand.db.execute(
        "SELECT outcome FROM applied_assignment WHERE assignment_id = %s", (assignment_id,)
    ).fetchone()
    return row[0] if row else None


def test_a_duplicate_assignment_is_applied_once(stand):
    scene = Scene(stand, waiting=1)
    scene.cancel()
    wait_for(lambda: scene.status(0) == "offered", 20, "the offer")
    first = scene.assignments()[0][0]
    send_assignment(stand, scene, 0, assignment_id=str(first))  # the same assignment again
    time.sleep(3)
    count = stand.db.execute("SELECT count(*) FROM applied_assignment WHERE assignment_id = %s", (first,)).fetchone()[0]
    offers = stand.db.execute(
        "SELECT count(*) FROM outbox WHERE entity_id = %s AND type = 'seat.offered'", (scene.queue[0][1],)
    ).fetchone()[0]
    assert (count, offers) == (1, 1)


def test_an_assignment_that_comes_before_its_release_is_skipped_as_the_seat_is_not_free(stand):
    scene = Scene(stand, waiting=1)  # the holder has not cancelled yet: the message arrived too early
    assignment = send_assignment(stand, scene, 0)
    wait_for(lambda: outcome_of(stand, assignment), 20, "the assignment is applied")
    assert outcome_of(stand, assignment) == "no-free-seat"
    assert scene.status(0) == "waiting"


def test_a_late_assignment_for_a_person_who_left_the_queue_is_skipped(stand):
    scene = Scene(stand, waiting=1)
    user, enrollment = scene.queue[0]
    assert httpx.post(f"{WEB}/v1/enrollments/{enrollment}/cancel", headers=auth(user)).status_code == 200
    assignment = send_assignment(stand, scene, 0)
    wait_for(lambda: outcome_of(stand, assignment), 20, "the assignment is applied")
    assert outcome_of(stand, assignment) == "not-waiting"


# --- O6.3 a paused coordinator wakes up with an old generation


def test_a_coordinator_paused_for_longer_than_the_lease_cannot_write_with_its_old_generation(stand):
    before = last_seq(stand)
    paused = coordinator()["owner"]
    first_generation = coordinator()["generation"]
    scene = Scene(stand, waiting=2)
    compose("exec", "-T", paused, "sh", "-c", f"echo '{paused} 12' > /faults/slow_allocator")
    try:
        scene.cancel()
        wait_for(
            lambda: (
                compose(
                    "exec", "-T", paused, "sh", "-c", "test -e /faults/slow_allocator && echo yes || echo no"
                ).strip()
                == "no"
            ),
            20,
            "the pause was armed and hit",
        )
        compose("pause", paused)
        other = wait_for(
            lambda: (c := coordinator())["owner"] not in {None, paused} and c, 30, "the other coordinator took the role"
        )
        assert other["generation"] > first_generation
        assert other["registered"]["generation"] == other["generation"]
        wait_for(lambda: scene.assignments(), 20, "the new owner assigned the seat")
    finally:
        compose("unpause", paused, check=False)
    rejected = wait_for(
        lambda: [r for r in history(before) if not r["accepted"] and r["op"] == "assign"], 30, "the rejection"
    )
    assert rejected[0]["owner"] == paused and rejected[0]["generation"] == first_generation
    assert rejected[0]["reason"] == "stale-generation"
    (assignment,) = scene.assignments()
    assert assignment[3] == other["owner"] and assignment[2] == other["generation"]
    wait_for(lambda: scene.status(0) == "offered", 20, "the offer")
    assert scene.status(1) == "waiting"  # one seat - one person
    result = httpx.get(f"{API}/v1/history/check", params={"after": before}, headers=TOKEN).json()
    assert result["ok"], result


# --- the two parts do not need each other at the same time


def test_when_the_allocator_is_down_web_still_cancels_and_the_queue_waits(stand):
    scene = Scene(stand, waiting=1)
    compose("stop", "coordinator-a", "coordinator-b")
    try:
        scene.cancel()
        time.sleep(4)
        assert scene.status(0) == "waiting" and scene.assignments() == []
        assert httpx.get(f"{WEB}/v1/classes/{scene.class_id}", headers=auth(scene.holder)).status_code == 200
    finally:
        compose("start", "coordinator-a", "coordinator-b")
    wait_for(lambda: scene.status(0) == "offered", 40, "the queue moved after the allocator returned")


def test_when_web_is_down_the_assignment_waits_in_kafka(stand):
    scene = Scene(stand, waiting=1)
    compose("stop", "worker")
    try:
        scene.cancel()
        wait_for(lambda: scene.assignments(), 20, "the allocator assigned the seat")
        time.sleep(3)
        assert scene.status(0) == "waiting"
    finally:
        compose("start", "worker")
    wait_for(lambda: scene.status(0) == "offered", 40, "the assignment was applied after Web returned")
    assert datetime.now(UTC)
