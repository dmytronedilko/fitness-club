"""Processing of accepted passes in Ray (DPC lab 3, О3.1 and О3.2).

Two threads sit between the bounded queue of lab 1 and the cluster. The dispatcher takes a request
from the queue only after it has got a place among the tasks in flight: at most IN_FLIGHT_LIMIT tasks
are submitted and not finished, whatever the speed of the executors. The rest wait in the queue, and
when the queue is full the API answers 429, so a slow cluster slows down the acceptance instead of
piling up tasks. The collector takes whatever result is ready first, not the oldest task.

The engine changes nothing in the resource. The state of a request is final when the receiver of
effects has committed; the engine only reads it, counts it and frees the place.
"""

import threading
import time
from collections import Counter
from typing import Protocol

from psycopg_pool import ConnectionPool

from ..domain.turnstile import Job, State
from ..platform import config
from ..platform.jsonlog import log
from . import store
from .bounded_queue import Admission, ThreadQueue
from .engine import slow_delay_s
from .raycluster import Executor, Handle
from .timings import Timings

CONNECT_RETRY_S = 1.0
GIVE_UP_AFTER_CLOSE_S = 5.0  # while closing, passes that cannot reach the cluster this long are failed


class Ledger(Protocol):
    """What the engine reads and writes in the database (a fake in the unit tests)."""

    def start(self) -> None: ...
    def stop(self) -> None: ...
    def mark_processing(self, entry_id: str) -> None: ...
    def state_of(self, entry_id: str) -> State: ...
    def fail(self, entry_id: str, reason: str) -> None: ...


class PostgresLedger:
    def __init__(self, size: int = 2) -> None:
        self._size = size
        self._pool: ConnectionPool | None = None

    def start(self) -> None:
        self._pool = ConnectionPool(
            config.DATABASE_URL,
            min_size=self._size,
            max_size=self._size,
            kwargs={"options": f"-c statement_timeout={config.STATEMENT_TIMEOUT_MS}"},
            open=False,
        )
        self._pool.open(wait=False)

    def stop(self) -> None:
        if self._pool is not None:
            self._pool.close()

    def mark_processing(self, entry_id: str) -> None:
        assert self._pool is not None
        with self._pool.connection() as conn:
            conn.execute(store.MARK_PROCESSING, (entry_id,))

    def state_of(self, entry_id: str) -> State:
        assert self._pool is not None
        with self._pool.connection() as conn:
            row = conn.execute("SELECT state FROM entry_request WHERE entry_id = %s", (entry_id,)).fetchone()
        return State(row[0]) if row else State.FAILED

    def fail(self, entry_id: str, reason: str) -> None:
        assert self._pool is not None
        with self._pool.connection() as conn:
            conn.execute(store.FAIL, (reason, entry_id))


def _retrying(action, what: str, entry_id: str):  # noqa: ANN001, ANN202 - tiny helper for the database calls
    """The database may be away for a moment; a pass must not be lost because of it."""
    while True:
        try:
            return action()
        except Exception as exc:  # noqa: BLE001
            log("ray.db_retry", what=what, entry_id=entry_id, error=type(exc).__name__)
            time.sleep(1)


class RayEngine:
    model = "ray"

    def __init__(
        self,
        limit: int,
        capacity: int,
        timings: Timings,
        outcomes: Counter[str],
        executor: Executor,
        ledger: Ledger,
        slow_ms=lambda: slow_delay_s() * 1000,  # noqa: ANN001
    ) -> None:
        if limit < 1:
            raise ValueError("IN_FLIGHT_LIMIT must be at least 1")
        self.workers = limit
        self.limit = limit
        self._queue: ThreadQueue[Job] = ThreadQueue(capacity)
        self._timings, self._outcomes = timings, outcomes
        self._executor, self._ledger, self._slow_ms = executor, ledger, slow_ms
        self._places = threading.BoundedSemaphore(limit)
        self._pending: dict[Handle, Job] = {}
        self._changed = threading.Condition()
        self._dispatching = True
        self._closing = False
        self._threads: list[threading.Thread] = []
        self.submitted = 0
        self.peak_in_flight = 0
        self.failed_to_run = 0
        self.reserve, self.put, self.release = self._queue.reserve, self._queue.put, self._queue.release
        self.counts, self.idle = self._queue.counts, self._queue.idle

    # --- life cycle ----------------------------------------------------------------------------------

    async def start(self) -> None:
        self._ledger.start()
        self._threads = [
            threading.Thread(target=self._dispatch, name="ray-dispatcher", daemon=True),
            threading.Thread(target=self._collect, name="ray-collector", daemon=True),
        ]
        for thread in self._threads:
            thread.start()

    async def stop(self) -> None:
        import asyncio

        self.close()
        for thread in self._threads:
            await asyncio.to_thread(thread.join)
        # leave the cluster at once: a killed client keeps its session on the head node for a grace period,
        # and the next connection of the same service waits for it
        await asyncio.to_thread(self._executor.reset)
        self._ledger.stop()

    def close(self) -> None:
        self._closing = True
        self._queue.close()

    def alive(self) -> int:
        return self.limit if all(thread.is_alive() for thread in self._threads) and self._threads else 0

    def in_flight_tasks(self) -> int:
        """Tasks submitted to Ray and not finished: never above IN_FLIGHT_LIMIT."""
        with self._changed:
            return len(self._pending)

    # --- the two threads -----------------------------------------------------------------------------

    def _connected(self) -> bool:
        began = time.monotonic()
        while True:
            try:
                self._executor.connect()
                log("ray.connected", waited_s=round(time.monotonic() - began, 1))
                return True
            except Exception as exc:  # noqa: BLE001
                log("ray.connect_failed", error=type(exc).__name__)
                if self._closing and time.monotonic() - began > GIVE_UP_AFTER_CLOSE_S:
                    return False
                time.sleep(CONNECT_RETRY_S)

    def _dispatch(self) -> None:
        while True:
            self._places.acquire()  # a place among the tasks in flight, before a request leaves the queue
            job = self._queue.get()
            if job is None:
                self._places.release()
                break
            self._timings.started(job.entry_id)
            if not self._connected():
                self._give_up(job, "ray-unavailable")
                continue
            try:
                _retrying(lambda job=job: self._ledger.mark_processing(job.entry_id), "mark_processing", job.entry_id)
                handle = self._executor.submit(job, self._slow_ms())
            except Exception as exc:  # noqa: BLE001
                log("ray.submit_failed", entry_id=job.entry_id, error=type(exc).__name__)
                self._executor.reset()
                self._give_up(job, "processing-error")
                continue
            with self._changed:
                self._pending[handle] = job
                self.submitted += 1
                self.peak_in_flight = max(self.peak_in_flight, len(self._pending))
                self._changed.notify_all()
        with self._changed:
            self._dispatching = False
            self._changed.notify_all()

    def _collect(self) -> None:
        while True:
            with self._changed:
                while not self._pending:
                    if not self._dispatching:
                        return
                    self._changed.wait(0.1)
                handles = list(self._pending)
            try:
                ready = self._executor.wait(handles, timeout=0.2)
            except Exception as exc:  # noqa: BLE001 - the connection to the cluster is gone
                log("ray.wait_failed", error=type(exc).__name__)
                self._executor.reset()
                self._lose_all()
                time.sleep(CONNECT_RETRY_S)
                continue
            for handle in ready:
                with self._changed:
                    job = self._pending.pop(handle, None)
                if job is not None:
                    self._finish(job, handle)

    # --- the end of a pass ---------------------------------------------------------------------------

    def _finish(self, job: Job, handle: Handle) -> None:
        try:
            self._executor.result(handle)
        except Exception as exc:  # noqa: BLE001 - the task ended in an error even after the retries of Ray
            self.failed_to_run += 1
            log("ray.task_failed", entry_id=job.entry_id, error=type(exc).__name__)
            _retrying(lambda: self._ledger.fail(job.entry_id, "processing-error"), "fail", job.entry_id)
        self._close_off(job)

    def _give_up(self, job: Job, reason: str) -> None:
        _retrying(lambda: self._ledger.fail(job.entry_id, reason), "fail", job.entry_id)
        self._close_off(job)

    def _lose_all(self) -> None:
        with self._changed:
            lost, self._pending = list(self._pending.values()), {}
        for job in lost:
            _retrying(lambda job=job: self._ledger.fail(job.entry_id, "processing-error"), "fail", job.entry_id)
            self._close_off(job)

    def _close_off(self, job: Job) -> None:
        state = _retrying(lambda: self._ledger.state_of(job.entry_id), "state_of", job.entry_id)
        self._timings.finished(job.entry_id)
        self._outcomes[state] += 1
        self._queue.task_done()
        self._places.release()


__all__ = ["Admission", "RayEngine", "PostgresLedger", "Ledger"]
