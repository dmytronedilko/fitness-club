"""Bounded queues built from a mutex and a condition variable.

The API handler must answer 429 *before* it writes anything, but the worker must not see a request
*before* its row is committed. So putting is split in two: `reserve` takes a place (or refuses at
once), and `put` fills the place after the commit (`release` gives it back if the commit failed).

A worker that finds the queue empty sleeps in `Condition.wait`, which releases the mutex for the
time of the wait; `put` wakes one sleeper with `notify`. There is no polling.
"""

import asyncio
import threading
from collections import deque
from enum import Enum


class Admission(Enum):
    ACCEPTED = "accepted"
    FULL = "full"
    CLOSED = "closed"


class _State[T]:
    """Counters shared by both variants. Every method is called with the mutex held."""

    def __init__(self, capacity: int) -> None:
        if capacity < 1:
            raise ValueError("queue capacity must be at least 1")
        self.capacity = capacity
        self.items: deque[T] = deque()
        self.reserved = 0
        self.taken = 0  # handed to workers and not finished yet
        self.closed = False

    def reserve(self) -> Admission:
        if self.closed:
            return Admission.CLOSED
        if len(self.items) + self.reserved >= self.capacity:
            return Admission.FULL
        self.reserved += 1
        return Admission.ACCEPTED

    def put(self, item: T) -> None:
        if self.reserved < 1:
            raise RuntimeError("put without a reservation")
        self.reserved -= 1
        self.items.append(item)

    def release(self) -> None:
        if self.reserved < 1:
            raise RuntimeError("release without a reservation")
        self.reserved -= 1

    def exhausted(self) -> bool:
        """Closed, and nothing is queued or about to be: a worker may leave."""
        return self.closed and not self.items and not self.reserved

    def idle(self) -> bool:
        return not self.items and not self.reserved and not self.taken


class ThreadQueue[T]:
    """For worker threads. `reserve`, `put` and `release` hold the mutex only for a few operations,
    so the event loop may call them directly."""

    def __init__(self, capacity: int) -> None:
        self._mutex = threading.Lock()
        self._changed = threading.Condition(self._mutex)
        self._state: _State[T] = _State(capacity)

    def reserve(self) -> Admission:
        with self._mutex:
            return self._state.reserve()

    def put(self, item: T) -> None:
        with self._changed:
            self._state.put(item)
            self._changed.notify()

    def release(self) -> None:
        with self._changed:
            self._state.release()
            self._changed.notify_all()  # a closing queue may have been waiting for this place only

    def get(self) -> T | None:
        """The next item; blocks while there is none. None means the queue is closed and empty."""
        with self._changed:
            while not self._state.items:
                if self._state.exhausted():
                    return None
                self._changed.wait()
            self._state.taken += 1
            return self._state.items.popleft()

    def task_done(self) -> None:
        with self._mutex:
            self._state.taken -= 1

    def close(self) -> None:
        with self._changed:
            self._state.closed = True
            self._changed.notify_all()

    def counts(self) -> tuple[int, int]:
        """(waiting in the queue, being processed)"""
        with self._mutex:
            return len(self._state.items), self._state.taken

    def idle(self) -> bool:
        with self._mutex:
            return self._state.idle()


class AsyncQueue[T]:
    """The same queue for worker coroutines of one event loop.

    Code between two awaits is atomic for coroutines, so the counters need no lock by themselves;
    the condition variable is what an empty-handed worker sleeps on.
    """

    def __init__(self, capacity: int) -> None:
        self._changed = asyncio.Condition()
        self._state: _State[T] = _State(capacity)
        self._wakeups: set[asyncio.Task[None]] = set()

    async def _notify(self) -> None:
        async with self._changed:
            self._changed.notify_all()

    def _wake(self) -> None:
        task = asyncio.get_running_loop().create_task(self._notify())
        self._wakeups.add(task)
        task.add_done_callback(self._wakeups.discard)

    def reserve(self) -> Admission:
        return self._state.reserve()

    def put(self, item: T) -> None:
        self._state.put(item)
        self._wake()

    def release(self) -> None:
        self._state.release()
        self._wake()

    async def get(self) -> T | None:
        async with self._changed:
            while not self._state.items:
                if self._state.exhausted():
                    return None
                await self._changed.wait()
            self._state.taken += 1
            return self._state.items.popleft()

    def task_done(self) -> None:
        self._state.taken -= 1

    def close(self) -> None:
        self._state.closed = True
        self._wake()

    def counts(self) -> tuple[int, int]:
        return len(self._state.items), self._state.taken

    def idle(self) -> bool:
        return self._state.idle()
