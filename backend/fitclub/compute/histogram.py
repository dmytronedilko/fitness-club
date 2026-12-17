"""Histogram of the length of a stay in the club, in minutes, computed in parts.

Every part makes its own dictionary {bin: count}; the dictionaries are joined at the end. The counts
are integers, so the order of joining cannot change the result: the parallel histogram equals the
sequential one exactly.

The stays come from one of two sources:
  generated  stay number i is a function of (seed, i): any part can compute its own range without
             the others, and the result does not depend on the number of processes;
  ledger     the real stays from `visit_ledger`: the time between an entry and the next exit of the same member.
"""

import math
import time
from typing import Any

from .parallel import Control, run_chunks

MASK = (1 << 64) - 1
MEDIAN_MIN = 65.0  # a typical stay: an hour with changing and a shower
SPREAD = 0.45  # σ of the logarithm: from half an hour to two hours in most visits
LONGEST_MIN = 360
PORTION = 4096


def splitmix64(x: int) -> int:
    x = (x + 0x9E3779B97F4A7C15) & MASK
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & MASK
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & MASK
    return x ^ (x >> 31)


def stay_minutes(seed: int, index: int) -> int:
    """Stay number `index` of the seed: log-normal around an hour, whole minutes from 1 to 360."""
    first = splitmix64(seed * 2 + index * 0x632BE59BD9B4E019)
    second = splitmix64(first)
    u1 = ((first >> 11) + 1) * 2.0**-53  # (0, 1]: the logarithm needs a positive number
    u2 = (second >> 11) * 2.0**-53
    z = math.sqrt(-2.0 * math.log(u1)) * math.cos(2.0 * math.pi * u2)
    return max(1, min(LONGEST_MIN, round(MEDIAN_MIN * math.exp(SPREAD * z))))


def kernel(args: tuple[Any, ...], chunk: tuple[int, int], control: Control | None) -> tuple[dict[int, int], int] | None:
    """The local dictionary {bin: count} and the sum of the minutes of the stays lo ≤ i < hi."""
    source, bin_minutes = args[0], args[1]
    lo, hi = chunk
    counts: dict[int, int] = {}
    total = 0
    seed, values = (args[2], None) if source == "generated" else (0, args[2])
    for start in range(lo, hi, PORTION):
        if control is not None and control.cancel.is_set():
            return None
        for index in range(start, min(start + PORTION, hi)):
            minutes = stay_minutes(seed, index) if values is None else values[index]
            total += minutes
            key = minutes // bin_minutes * bin_minutes
            counts[key] = counts.get(key, 0) + 1
    return counts, total


def split(n: int, parts: int) -> list[tuple[int, int]]:
    return [(n * k // parts, n * (k + 1) // parts) for k in range(parts)]


def histogram(
    source: str, n: int, bin_minutes: int, workers: int, seed: int = 0, values: list[int] | None = None
) -> dict:
    """The histogram with `workers` processes (one process for workers=1), and what it cost."""
    began = time.monotonic()
    data = seed if source == "generated" else values
    report = run_chunks(kernel, (source, bin_minutes, data), split(n, workers), workers, dynamic=False)
    joined_at = time.monotonic()
    counts: dict[int, int] = {}
    minutes_sum = 0
    for index in sorted(report.partials):
        local, local_minutes = report.partials[index]
        minutes_sum += local_minutes
        for key, count in local.items():
            counts[key] = counts.get(key, 0) + count
    rows = [{"from": key, "to": key + bin_minutes, "count": counts[key]} for key in sorted(counts)]
    return {
        "source": source,
        "n": n,
        "bin_minutes": bin_minutes,
        "workers": workers,
        "histogram": rows,
        "total": sum(counts.values()),
        "minutes_sum": minutes_sum,
        "wall_s": time.monotonic() - began,
        "phases": {
            "start_s": report.start_s,
            "compute_s": report.compute_s,
            "collect_s": report.collect_s,
            "merge_s": time.monotonic() - joined_at,
        },
    }


def sequential(
    source: str, n: int, bin_minutes: int, seed: int = 0, values: list[int] | None = None
) -> tuple[dict[int, int], int]:
    """The same counts in this process, with no processes at all: what the parallel result must equal."""
    data = seed if source == "generated" else values
    result = kernel((source, bin_minutes, data), (0, n), None)
    assert result is not None
    return result
