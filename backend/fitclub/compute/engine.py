"""The pool of exactly WORKERS workers behind the bounded queue, in two execution models.

A worker takes a request, marks it `processing`, performs the slow membership check (100-400 ms,
outside any lock or transaction) and then applies the change in a short critical section.
"""

import asyncio
import random
import threading
import time
from collections import Counter
from typing import Protocol

from psycopg_pool import ConnectionPool

from ..domain import turnstile as rules
from ..domain.turnstile import Job, State
from ..platform import config, db
from ..platform.jsonlog import log
from . import store
from .bounded_queue import Admission, AsyncQueue, ThreadQueue
from .timings import Timings


def slow_delay_s() -> float:
    return random.uniform(config.SLOW_MIN_MS, config.SLOW_MAX_MS) / 1000


class Engine(Protocol):
    model: str
    workers: int

    async def start(self) -> None: ...
    async def stop(self) -> None: ...
    def reserve(self) -> Admission: ...
    def put(self, job: Job) -> None: ...
    def release(self) -> None: ...
    def close(self) -> None: ...
    def counts(self) -> tuple[int, int]: ...
    def idle(self) -> bool: ...
    def alive(self) -> int: ...


class ThreadEngine:
    """WORKERS operating-system threads; blocking sleep and blocking psycopg."""

    model = "threads"

    def __init__(self, workers: int, capacity: int, timings: Timings, outcomes: Counter[str]) -> None:
        self.workers = workers
        self._queue: ThreadQueue[Job] = ThreadQueue(capacity)
        self._timings = timings
        self._outcomes = outcomes
        self._threads: list[threading.Thread] = []
        self._pool: ConnectionPool | None = None
        self.reserve, self.put, self.release = self._queue.reserve, self._queue.put, self._queue.release
        self.close, self.counts, self.idle = self._queue.close, self._queue.counts, self._queue.idle

    async def start(self) -> None:
        self._pool = ConnectionPool(
            config.DATABASE_URL,
            min_size=self.workers,
            max_size=self.workers,
            kwargs={"options": f"-c statement_timeout={config.STATEMENT_TIMEOUT_MS}"},
            open=False,
        )
        self._pool.open(wait=False)
        self._threads = [
            threading.Thread(target=self._work, name=f"entry-worker-{i}", daemon=True) for i in range(self.workers)
        ]
        for thread in self._threads:
            thread.start()

    async def stop(self) -> None:
        self.close()
        for thread in self._threads:
            await asyncio.to_thread(thread.join)
        if self._pool is not None:
            self._pool.close()

    def alive(self) -> int:
        return sum(thread.is_alive() for thread in self._threads)

    def _work(self) -> None:
        while (job := self._queue.get()) is not None:
            self._timings.started(job.entry_id)
            try:
                state = self._process(job)
            except Exception as exc:  # noqa: BLE001 - whatever went wrong, the request must reach a final state
                log("entry.failed", entry_id=job.entry_id, error=type(exc).__name__)
                state = self._fail(job)
            self._timings.finished(job.entry_id)
            self._outcomes[state] += 1
            self._queue.task_done()

    def _process(self, job: Job) -> State:
        assert self._pool is not None
        with self._pool.connection() as conn:
            conn.execute(store.MARK_PROCESSING, (job.entry_id,))
        time.sleep(slow_delay_s())  # the slow call: no connection and no lock are held here
        with self._pool.connection() as conn:
            row = conn.execute(store.READ_PASS, (job.member_id,)).fetchone()
            conn.commit()
            reason = rules.membership_refusal(job.direction, row[0] if row else None)
            if reason is not None:
                conn.execute(store.FINISH, (State.REJECTED, reason, job.entry_id))
                return State.REJECTED
            return store.apply(conn, job, config.RESOURCE_MODE == "unprotected", config.RACE_WINDOW_MS / 1000)

    def _fail(self, job: Job) -> State:
        assert self._pool is not None
        while True:
            try:
                with self._pool.connection() as conn:
                    conn.execute(store.FAIL, ("processing-error", job.entry_id))
                return State.FAILED
            except Exception as exc:  # noqa: BLE001 - the database is away; keep trying
                log("entry.fail_retry", entry_id=job.entry_id, error=type(exc).__name__)
                time.sleep(1)


class AsyncEngine:
    """WORKERS coroutines on the event loop of the API; awaitable sleep and async psycopg."""

    model = "async"

    def __init__(self, workers: int, capacity: int, timings: Timings, outcomes: Counter[str]) -> None:
        self.workers = workers
        self._capacity = capacity
        self._queue: AsyncQueue[Job] = AsyncQueue(capacity)
        self._timings = timings
        self._outcomes = outcomes
        self._tasks: list[asyncio.Task[None]] = []
        self.reserve, self.put, self.release = self._queue.reserve, self._queue.put, self._queue.release
        self.close, self.counts, self.idle = self._queue.close, self._queue.counts, self._queue.idle

    async def start(self) -> None:
        self._tasks = [asyncio.create_task(self._work(), name=f"entry-worker-{i}") for i in range(self.workers)]

    async def stop(self) -> None:
        self.close()
        await asyncio.gather(*self._tasks)

    def alive(self) -> int:
        return sum(not task.done() for task in self._tasks)

    async def _work(self) -> None:
        while (job := await self._queue.get()) is not None:
            self._timings.started(job.entry_id)
            try:
                state = await self._process(job)
            except Exception as exc:  # noqa: BLE001 - whatever went wrong, the request must reach a final state
                log("entry.failed", entry_id=job.entry_id, error=type(exc).__name__)
                state = await self._fail(job)
            self._timings.finished(job.entry_id)
            self._outcomes[state] += 1
            self._queue.task_done()

    async def _process(self, job: Job) -> State:
        async with db.connection() as conn:
            await conn.execute(store.MARK_PROCESSING, (job.entry_id,))
        await asyncio.sleep(slow_delay_s())  # the slow call: no connection and no lock are held here
        async with db.connection() as conn:
            row = await (await conn.execute(store.READ_PASS, (job.member_id,))).fetchone()
            await conn.commit()
            reason = rules.membership_refusal(job.direction, row["entries_left"] if row else None)
            if reason is not None:
                await conn.execute(store.FINISH, (State.REJECTED, reason, job.entry_id))
                return State.REJECTED
            return await store.apply_async(
                conn, job, config.RESOURCE_MODE == "unprotected", config.RACE_WINDOW_MS / 1000
            )

    async def _fail(self, job: Job) -> State:
        while True:
            try:
                async with db.connection() as conn:
                    await conn.execute(store.FAIL, ("processing-error", job.entry_id))
                return State.FAILED
            except Exception as exc:  # noqa: BLE001 - the database is away; keep trying
                log("entry.fail_retry", entry_id=job.entry_id, error=type(exc).__name__)
                await asyncio.sleep(1)


def create(model: str, workers: int, capacity: int, timings: Timings, outcomes: Counter[str]) -> Engine:
    engines = {"threads": ThreadEngine, "async": AsyncEngine}
    if model not in engines:
        raise ValueError(f"WORKER_MODEL must be one of {sorted(engines)}, got {model!r}")
    return engines[model](workers, capacity, timings, outcomes)
