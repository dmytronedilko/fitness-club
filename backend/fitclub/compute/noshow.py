"""Forecast of no-shows by Monte Carlo, on the real schedule of the Web part.

Model: every class is booked up to its capacity, every booked person fails to come with the same
probability p, independently of the others. The number of no-shows of a class with k bookings is
Binomial(k, p); its exact mean k·p and the exact chance of at least one free place 1 − (1−p)ᵏ are
known, so the simulation can be compared with them (and, in the experiment, with quadrature).

The random numbers are tied to the block of samples, not to the process: block b of seed s always
uses `Random(s·1000003 + b)`, so the answer is the same for 1, 2 or 4 processes. Every statistic is
a sum of integers, so joining the parts in any order gives the same result.
"""

import math
import random
import time
from typing import Any

from .parallel import Control, run_chunks

BLOCK = 256  # samples drawn from one generator


def block_sizes(samples: int) -> list[int]:
    blocks, rest = divmod(samples, BLOCK)
    return [BLOCK] * blocks + ([rest] if rest else [])


def kernel(
    args: tuple[int, tuple[int, ...], float, int], chunk: tuple[int, int], control: Control | None
) -> list | None:
    """Over the blocks lo ≤ b < hi: per class Σd, Σd² and the samples with d ≥ 1; the same for the whole day."""
    seed, bookings, p, samples = args
    lo, hi = chunk
    classes = len(bookings)
    sums, squares, any_free = [0] * classes, [0] * classes, [0] * classes
    total_sum = total_squares = 0
    for block in range(lo, hi):
        if control is not None and control.cancel.is_set():
            return None
        rng = random.Random(seed * 1_000_003 + block)
        draw = rng.binomialvariate
        for _ in range(min(BLOCK, samples - block * BLOCK)):
            day = 0
            for index, booked in enumerate(bookings):
                missed = draw(booked, p)
                sums[index] += missed
                squares[index] += missed * missed
                any_free[index] += missed > 0
                day += missed
            total_sum += day
            total_squares += day * day
    return [sums, squares, any_free, total_sum, total_squares]


def split(blocks: int, parts: int) -> list[tuple[int, int]]:
    return [(blocks * k // parts, blocks * (k + 1) // parts) for k in range(parts)]


def forecast(classes: list[dict[str, Any]], p: float, samples: int, workers: int, seed: int) -> dict[str, Any]:
    """Estimates and exact values for every class and for the whole schedule, with `workers` processes."""
    began = time.monotonic()
    bookings = tuple(c["bookings"] for c in classes)
    blocks = len(block_sizes(samples))
    report = run_chunks(kernel, (seed, bookings, p, samples), split(blocks, workers), workers, dynamic=False)
    joined_at = time.monotonic()
    parts = [report.partials[index] for index in sorted(report.partials)]
    count = len(classes)
    sums = [sum(part[0][i] for part in parts) for i in range(count)]
    squares = [sum(part[1][i] for part in parts) for i in range(count)]
    free = [sum(part[2][i] for part in parts) for i in range(count)]
    total_sum = sum(part[3] for part in parts)
    total_squares = sum(part[4] for part in parts)

    def estimate(total: int, square: int, exact_mean: float, exact_var: float) -> dict[str, float]:
        mean = total / samples
        variance = max(square / samples - mean * mean, 0.0) * samples / max(samples - 1, 1)
        stderr = math.sqrt(variance / samples)
        return {
            "mean": mean,
            "stderr": stderr,
            "exact_mean": exact_mean,
            "error": abs(mean - exact_mean),
            "exact_stderr": math.sqrt(exact_var / samples),
        }

    rows = []
    for i, booking in enumerate(classes):
        k = booking["bookings"]
        rows.append(
            {
                **{key: booking[key] for key in ("class_id", "title", "starts_at", "capacity", "bookings")},
                "no_shows": estimate(sums[i], squares[i], k * p, k * p * (1 - p)),
                "free_place": {"estimate": free[i] / samples, "exact": 1 - (1 - p) ** k},
            }
        )
    exact_mean = sum(c["bookings"] for c in classes) * p
    exact_var = sum(c["bookings"] for c in classes) * p * (1 - p)
    return {
        "no_show_probability": p,
        "samples": samples,
        "seed": seed,
        "workers": workers,
        "classes": rows,
        "total": estimate(total_sum, total_squares, exact_mean, exact_var),
        "wall_s": time.monotonic() - began,
        "phases": {
            "start_s": report.start_s,
            "compute_s": report.compute_s,
            "collect_s": report.collect_s,
            "merge_s": time.monotonic() - joined_at,
        },
    }
