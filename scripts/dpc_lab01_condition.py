#!/usr/bin/env python3
"""Bounded queue implemented with a mutex and condition variables."""
from collections import deque
from threading import Condition, Lock, Thread


class BoundedQueue:
    def __init__(self, capacity):
        lock = Lock()
        self.not_empty = Condition(lock)
        self.not_full = Condition(lock)
        self.queue = deque()
        self.capacity = capacity
        self.closed = False

    def put(self, value):
        with self.not_full:
            self.not_full.wait_for(lambda: len(self.queue) < self.capacity or self.closed)
            if self.closed:
                raise RuntimeError("queue closed")
            self.queue.append(value)
            self.not_empty.notify()

    def get(self):
        with self.not_empty:
            self.not_empty.wait_for(lambda: self.queue or self.closed)
            if not self.queue:
                return None
            result = self.queue.popleft()
            self.not_full.notify()
            return result

    def close(self):
        with self.not_empty:
            self.closed = True
            self.not_empty.notify_all()
            self.not_full.notify_all()


if __name__ == "__main__":
    queue = BoundedQueue(8)
    received = []

    def consumer():
        while (item := queue.get()) is not None:
            received.append(item)

    workers = [Thread(target=consumer) for _ in range(4)]
    for worker in workers:
        worker.start()
    for value in range(100):
        queue.put(value)
    queue.close()
    for worker in workers:
        worker.join()
    assert sorted(received) == list(range(100))
    print("100 accepted, 100 processed, 4 drained workers")
