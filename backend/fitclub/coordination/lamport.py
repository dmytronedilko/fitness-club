"""Lamport logical clock (D6.2): a counter that grows on every event and jumps over what it has heard.

    clock.tick()        a local event or a send: the value is the timestamp of the event
    clock.merge(seen)   a receive: max(own, seen) + 1

If event X happened before event Y (in one process, or X was sent and Y is its receipt), then stamp(X) < stamp(Y).
The reverse does not follow: a smaller stamp does not prove "before".
"""

import threading


class Lamport:
    def __init__(self, start: int = 0) -> None:
        self._value = start
        self._lock = threading.Lock()

    @property
    def value(self) -> int:
        return self._value

    def tick(self) -> int:
        with self._lock:
            self._value += 1
            return self._value

    def merge(self, seen: int) -> int:
        with self._lock:
            self._value = max(self._value, seen) + 1
            return self._value
