"""Request metrics of one process, rendered in the two formats the courses expect.

Web roles answer GET /metrics with the Prometheus text format (`prometheus()`). The DPC role
answers GET /metrics with JSON (`snapshot()`) and GET /metrics/prom with the text format.
Values that only the domain code knows (queue length, refusals) are added with `gauge()`.
"""

import statistics
import threading
import time
from collections import Counter, deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager

BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
WINDOW = 2000  # percentiles follow the current load, not the whole run
# Service routes would hide the latency of the real requests in the percentiles.
SERVICE_ROUTES = frozenset({"/health", "/ready", "/metrics", "/metrics/prom"})

_lock = threading.Lock()
_requests: Counter[tuple[str, str, int]] = Counter()
_buckets: Counter[tuple[str, float]] = Counter()
_sum: Counter[str] = Counter()
_count: Counter[str] = Counter()
_latencies_ms: deque[float] = deque(maxlen=WINDOW)
_in_flight = 0
_gauges: dict[str, Callable[[], float | int]] = {}
_sections: dict[str, Callable[[], dict[str, object]]] = {}
_started = time.monotonic()


def gauge(name: str, read: Callable[[], float | int]) -> None:
    _gauges[name] = read


def section(name: str, read: Callable[[], dict[str, object]]) -> None:
    """A structured value of the JSON snapshot; it has no place in the Prometheus text."""
    _sections[name] = read


@contextmanager
def in_flight() -> Iterator[None]:
    global _in_flight
    with _lock:
        _in_flight += 1
    try:
        yield
    finally:
        with _lock:
            _in_flight -= 1


def in_flight_count() -> int:
    """Requests being served right now (the drain of an instance waits for this to become 0)."""
    with _lock:
        return _in_flight


def observe(method: str, route: str, status: int, seconds: float) -> None:
    with _lock:
        _requests[(method, route, status)] += 1
        _sum[route] += seconds
        _count[route] += 1
        for bound in BUCKETS:
            if seconds <= bound:
                _buckets[(route, bound)] += 1
        if route not in SERVICE_ROUTES:
            _latencies_ms.append(seconds * 1000)


def _percentile(values: list[float], q: int) -> float | None:
    if not values:
        return None
    if len(values) == 1:
        return round(values[0], 1)
    return round(statistics.quantiles(values, n=100, method="inclusive")[q - 1], 1)


def snapshot() -> dict[str, object]:
    with _lock:
        values = list(_latencies_ms)
        statuses: Counter[int] = Counter()
        for (_, _, status), n in _requests.items():
            statuses[status] += n
        current = _in_flight

    return {
        "uptime_s": round(time.monotonic() - _started, 1),
        "latency_ms": {f"p{q}": _percentile(values, q) for q in (50, 95, 99)},
        "in_flight": current,
        "responses": {str(code): n for code, n in sorted(statuses.items())},
        **{name: read() for name, read in _gauges.items()},
        **{name: read() for name, read in _sections.items()},
    }


def _label(value: object) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"')


def prometheus() -> str:
    snap = snapshot()
    lines = [f"uptime_seconds {snap['uptime_s']}"]
    if "in_flight" not in _gauges:  # a role may give the name its own meaning
        lines.append(f"in_flight {snap['in_flight']}")
    for q, value in snap["latency_ms"].items():
        if value is not None:
            lines.append(f'latency_ms{{quantile="{q}"}} {value}')
    for status, n in snap["responses"].items():
        lines.append(f'responses_total{{status="{status}"}} {n}')
    for name in _gauges:
        lines.append(f"{name} {snap[name]}")

    with _lock:
        lines.append("# TYPE http_requests_total counter")
        for (method, route, status), n in sorted(_requests.items()):
            lines.append(
                f'http_requests_total{{method="{_label(method)}",route="{_label(route)}",status="{status}"}} {n}'
            )
        lines.append("# TYPE http_request_duration_seconds histogram")
        for route in sorted(_count):
            r = _label(route)
            for bound in BUCKETS:
                lines.append(
                    f'http_request_duration_seconds_bucket{{route="{r}",le="{bound}"}} {_buckets[(route, bound)]}'
                )
            lines.append(f'http_request_duration_seconds_bucket{{route="{r}",le="+Inf"}} {_count[route]}')
            lines.append(f'http_request_duration_seconds_sum{{route="{r}"}} {_sum[route]:.6f}')
            lines.append(f'http_request_duration_seconds_count{{route="{r}"}} {_count[route]}')

    return "\n".join(lines) + "\n"
