"""When each request arrived, started, finished and was first handed out, by the monotonic clock.

The marks live in the memory of the process: a monotonic clock means nothing in another process.
"""

import statistics
import threading
import time
from collections import OrderedDict, deque
from collections.abc import Callable
from dataclasses import dataclass

SAMPLE = 5000  # percentiles are computed over this many most recent values of each interval
TRACKED = 100_000  # requests whose marks are kept; the oldest are dropped first

INTERVALS = {
    "queue_wait": "from arrival of POST /v1/entries until a worker took the request",
    "processing": "from a worker taking the request until its final state was committed",
    "total": "from arrival of POST /v1/entries until the final state was committed",
    "delivery_wait": "from the final state until the first GET that returned it",
}


@dataclass
class Marks:
    accepted: float
    started: float | None = None
    finished: float | None = None
    delivered: float | None = None


class Timings:
    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock = clock
        self._lock = threading.Lock()
        self._marks: OrderedDict[str, Marks] = OrderedDict()
        self._samples: dict[str, deque[float]] = {name: deque(maxlen=SAMPLE) for name in INTERVALS}

    def accepted(self, entry_id: str, at: float) -> None:
        with self._lock:
            self._marks[entry_id] = Marks(accepted=at)
            while len(self._marks) > TRACKED:
                self._marks.popitem(last=False)

    def forget(self, entry_id: str) -> None:
        with self._lock:
            self._marks.pop(entry_id, None)

    def started(self, entry_id: str) -> None:
        with self._lock:
            marks = self._marks.get(entry_id)
            if marks is not None and marks.started is None:
                marks.started = self.clock()
                self._samples["queue_wait"].append(marks.started - marks.accepted)

    def finished(self, entry_id: str) -> None:
        with self._lock:
            marks = self._marks.get(entry_id)
            if marks is not None and marks.started is not None and marks.finished is None:
                marks.finished = self.clock()
                self._samples["processing"].append(marks.finished - marks.started)
                self._samples["total"].append(marks.finished - marks.accepted)

    def publishable(self, entry_id: str) -> bool:
        """May GET show a final state of this request yet?

        The commit happens a moment before the `finished` mark is taken. Until the mark exists the
        result is not handed out, otherwise a delivery could be recorded before the finish.
        """
        with self._lock:
            marks = self._marks.get(entry_id)
            return marks is None or marks.finished is not None

    def delivered(self, entry_id: str) -> None:
        """Record the first hand-out of a final result; later calls change nothing."""
        with self._lock:
            marks = self._marks.get(entry_id)
            if marks is not None and marks.finished is not None and marks.delivered is None:
                marks.delivered = self.clock()
                self._samples["delivery_wait"].append(marks.delivered - marks.finished)

    def of(self, entry_id: str) -> dict[str, float | None] | None:
        """Durations of one request in milliseconds; None for a request of another process."""
        with self._lock:
            m = self._marks.get(entry_id)
            if m is None:
                return None

            def ms(start: float | None, end: float | None) -> float | None:
                return None if start is None or end is None else round((end - start) * 1000, 3)

            return {
                "queue_wait_ms": ms(m.accepted, m.started),
                "processing_ms": ms(m.started, m.finished),
                "total_ms": ms(m.accepted, m.finished),
                "delivery_wait_ms": ms(m.finished, m.delivered),
            }

    def summary(self) -> dict[str, object]:
        with self._lock:
            samples = {name: list(values) for name, values in self._samples.items()}
        out: dict[str, object] = {}
        for name, values in samples.items():
            out[name] = {
                "interval": INTERVALS[name],
                "count": len(values),
                **{f"p{q}": _percentile(values, q) for q in (50, 95, 99)},
            }
        return {"sample": f"the most recent {SAMPLE} requests of this process, per interval", **out}


def _percentile(values: list[float], q: int) -> float | None:
    if not values:
        return None
    if len(values) == 1:
        return round(values[0] * 1000, 1)
    return round(statistics.quantiles(values, n=100, method="inclusive")[q - 1] * 1000, 1)
