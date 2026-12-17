"""The Ray engine (DPC lab 3, О3.1 and О3.2) with a fake cluster: the limit, the order of results, failures."""

import asyncio
import threading
import time
from collections import Counter
from datetime import UTC, datetime

import pytest

from fitclub.compute import entries
from fitclub.compute.bounded_queue import Admission
from fitclub.compute.ray_engine import RayEngine
from fitclub.compute.raycluster import Handle
from fitclub.compute.timings import Timings
from fitclub.domain.turnstile import Direction, Job, State


class FakeCluster:
    """Tasks that end when the test says so."""

    mode = "fake"

    def __init__(self):
        self.lock = threading.Lock()
        self.submitted: list[Handle] = []
        self.finished: set[Handle] = set()
        self.broken: set[str] = set()
        self.everything_ends = False  # at the end of a test all tasks, also the later ones, finish

    def connect(self):
        pass

    def reset(self):
        pass

    def submit(self, job, slow_ms):
        handle = Handle(object(), job)
        with self.lock:
            self.submitted.append(handle)
        return handle

    def wait(self, handles, timeout):
        time.sleep(0.005)
        with self.lock:
            return [h for h in handles if self.everything_ends or h in self.finished]

    def result(self, handle):
        if handle.job.entry_id in self.broken:
            raise RuntimeError("the executor was lost more times than the retries allow")
        return {"decision": "applied"}

    def end(self, *indexes):
        with self.lock:
            self.finished.update(self.submitted[i] for i in indexes)


class FakeLedger:
    def __init__(self):
        self.processing: list[str] = []
        self.failed: dict[str, str] = {}
        self.closed_in_order: list[str] = []

    def start(self):
        pass

    def stop(self):
        pass

    def mark_processing(self, entry_id):
        self.processing.append(entry_id)

    def state_of(self, entry_id):
        self.closed_in_order.append(entry_id)
        return State.FAILED if entry_id in self.failed else State.DONE

    def fail(self, entry_id, reason):
        self.failed[entry_id] = reason


def job(n: int) -> Job:
    return Job(f"e{n}", "u", "c", Direction.IN)


def until(condition, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not reached"
        time.sleep(0.005)


@pytest.fixture
def stand():
    cluster, ledger, outcomes = FakeCluster(), FakeLedger(), Counter()
    holder = {}

    def make(limit, capacity=50):
        engine = RayEngine(limit, capacity, Timings(), outcomes, cluster, ledger, slow_ms=lambda: 1.0)
        holder["engine"] = engine
        asyncio.run(engine.start())
        return engine

    yield make, cluster, ledger, outcomes
    engine = holder.get("engine")
    if engine is not None:
        cluster.everything_ends = True
        engine.close()
        asyncio.run(engine.stop())


def offer(engine, count):
    for n in range(count):
        assert engine.reserve() is Admission.ACCEPTED
        engine.put(job(n))


def test_no_more_tasks_than_the_limit_are_submitted_however_many_wait(stand):
    make, cluster, ledger, _ = stand
    engine = make(limit=3)
    offer(engine, 10)
    until(lambda: len(cluster.submitted) == 3)
    time.sleep(0.2)  # a longer look: the fourth must not appear while nothing has finished
    assert len(cluster.submitted) == 3 and engine.in_flight_tasks() == 3
    assert engine.counts()[0] == 7  # the other seven wait in the queue of lab 1


def test_a_finished_task_frees_exactly_one_place(stand):
    make, cluster, _, outcomes = stand
    engine = make(limit=2)
    offer(engine, 5)
    until(lambda: len(cluster.submitted) == 2)
    cluster.end(0)
    until(lambda: len(cluster.submitted) == 3)
    time.sleep(0.1)
    assert len(cluster.submitted) == 3 and engine.peak_in_flight == 2


def test_the_result_that_is_ready_first_is_taken_first_not_the_oldest(stand):
    make, cluster, ledger, _ = stand
    engine = make(limit=3)
    offer(engine, 3)
    until(lambda: len(cluster.submitted) == 3)
    cluster.end(2)  # the last submitted task ends first
    until(lambda: ledger.closed_in_order == ["e2"])
    cluster.end(0, 1)
    until(lambda: len(ledger.closed_in_order) == 3)


def test_a_task_that_ended_in_an_error_fails_the_request_and_frees_the_place(stand):
    make, cluster, ledger, outcomes = stand
    cluster.broken.add("e0")
    engine = make(limit=1)
    offer(engine, 2)
    until(lambda: len(cluster.submitted) == 1)
    cluster.end(0)
    until(lambda: ledger.failed == {"e0": "processing-error"})
    until(lambda: len(cluster.submitted) == 2)  # the place was given back
    assert outcomes[State.FAILED] == 1 and engine.failed_to_run == 1


def test_a_full_queue_refuses_before_anything_is_written(stand):
    make, cluster, _, _ = stand
    engine = make(limit=1, capacity=2)
    offer(engine, 1)
    until(lambda: len(cluster.submitted) == 1)  # one in flight, the queue is empty again
    offer(engine, 2)
    assert engine.reserve() is Admission.FULL


def test_the_limit_must_be_positive():
    with pytest.raises(ValueError):
        RayEngine(0, 5, Timings(), Counter(), FakeCluster(), FakeLedger())


# --- Idempotency-Key (Д3.3), the pure parts


def body(**changes):
    values = {
        "entry_id": "e1",
        "member_id": "u1",
        "club_id": "c1",
        "direction": "in",
        "event_time": datetime(2026, 12, 18, 9, 0, tzinfo=UTC),
    }
    return entries.EntryCreate(**{**values, **changes})


def test_the_same_body_has_the_same_fingerprint_and_another_body_another():
    assert entries.fingerprint(body()) == entries.fingerprint(body())
    assert entries.fingerprint(body()) != entries.fingerprint(body(direction="out"))
    assert entries.fingerprint(body()) != entries.fingerprint(body(entry_id="e2"))


@pytest.mark.parametrize("value", ["abcdefgh", "k" * 128, "key-123456-7"])
def test_a_fine_key_is_accepted(value):
    assert entries.check_key(value) == value


@pytest.mark.parametrize("value", ["short", "k" * 129, "has space in it", "кириличний-ключ"])
def test_a_malformed_key_is_refused(value):
    with pytest.raises(entries.Problem) as caught:
        entries.check_key(value)
    assert caught.value.status == 400


def test_no_key_means_no_check():
    assert entries.check_key(None) is None
