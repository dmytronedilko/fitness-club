"""The forecast of the day: visits per day as the integral of the intensity of visitors.

    λ(t) = A + B·sin²(πt/16),  t in hours from 7:00, [0; 16], visitors per hour
    F(t) = (A + B/2)·t − (4B/π)·sin(πt/8)      the antiderivative: F' = λ

The integral of λ over [a; b] is F(b) − F(a): the reference of every run. This module holds what
does not depend on processes: the three quadrature rules, the three orders of summation, the
split of the nodes into parts and the bound of the error. A process computes the sum of its own
part (`part_sum`); `parallel.py` runs the parts and joins the sums.
"""

import math
from collections.abc import Callable
from dataclasses import dataclass

DAY_HOURS = 16.0
K = math.pi / DAY_HOURS
UNIT_ROUNDOFF = 2.0**-53  # u of IEEE 754 double

METHODS = ("midpoint", "trapezoid", "simpson")
ORDERS = ("naive", "pairwise", "kahan")
ORDER_OF_METHOD = {"midpoint": 2, "trapezoid": 2, "simpson": 4}  # the power of h in the error of the method
PAIRWISE_BLOCK = 128


def intensity(t: float, base: float, peak: float) -> float:
    return base + peak * math.sin(K * t) ** 2


def antiderivative(t: float, base: float, peak: float) -> float:
    return (base + peak / 2) * t - 4 * peak / math.pi * math.sin(math.pi * t / 8)


def reference(a: float, b: float, base: float, peak: float) -> float:
    return antiderivative(b, base, peak) - antiderivative(a, base, peak)


@dataclass(frozen=True, slots=True)
class Spec:
    """One integral: the interval, the number of parts, the rule and the order of summation."""

    a: float
    b: float
    n: int
    method: str
    order: str
    base: float
    peak: float
    portion: int = 4096  # nodes between two looks at the cancel signal (and two updates of a shared sum)
    skew: int = 0  # experiment only: node i costs 1 + skew·i/n evaluations, the value stays the same

    @property
    def h(self) -> float:
        return (self.b - self.a) / self.n

    @property
    def align(self) -> int:
        """Parts of Simpson's rule start at even nodes, so that the weights 4, 2, 4, … stay in place."""
        return 2 if self.method == "simpson" else 1


# --- error bounds ---------------------------------------------------------------------------------


def method_error_bound(spec: Spec) -> float:
    """Upper bound of |I_n − I| of the rule, from the derivative of λ on the interval.

    λ'' = (B/2)(π/8)²·cos(πt/8), λ'''' = −(B/2)(π/8)⁴·cos(πt/8): the cosine is at most 1.
    midpoint: (b−a)h²·max|λ''|/24; trapezoid: (b−a)h²·max|λ''|/12; Simpson: (b−a)h⁴·max|λ⁗|/180.
    """
    length, h, half = spec.b - spec.a, spec.h, spec.peak / 2
    if spec.method == "midpoint":
        return length * h**2 * half * (math.pi / 8) ** 2 / 24
    if spec.method == "trapezoid":
        return length * h**2 * half * (math.pi / 8) ** 2 / 12
    return length * h**4 * half * (math.pi / 8) ** 4 / 180


def rounding_error_bound(spec: Spec) -> float:
    """Upper bound of the rounding error of the sum, relative to the sum of the absolute terms.

    Every term has its own relative error of about 2u (sin, the square, the product). The sum of
    N terms in order `naive` adds (N−1)·u, `pairwise` ⌈log₂N⌉·u, `kahan` about 2u (plus O(N·u²)).
    All terms are positive, so the sum of the absolute values is the sum itself.
    """
    nodes = spec.n + (1 if spec.method != "midpoint" else 0)
    if spec.order == "naive":
        adds = nodes
    elif spec.order == "pairwise":
        adds = math.ceil(math.log2(max(nodes, 2))) + PAIRWISE_BLOCK
    else:
        adds = 2 + nodes * UNIT_ROUNDOFF
    return (adds + 3) * UNIT_ROUNDOFF


def tolerance(spec: Spec) -> float:
    """Relative error that a correct run may have: the bound of the method plus the bound of rounding."""
    exact = abs(reference(spec.a, spec.b, spec.base, spec.peak))
    return method_error_bound(spec) / exact + rounding_error_bound(spec)


# --- the split into parts ---------------------------------------------------------------------------


def split(n: int, parts: int, align: int = 1) -> list[tuple[int, int]]:
    """Node indices [lo, hi) of `parts` pieces: no gaps, no overlap, borders at multiples of `align`."""
    borders = [min(n, (n * k // parts) // align * align) for k in range(parts)] + [n]
    return [(borders[k], borders[k + 1]) for k in range(parts)]


# --- orders of summation ----------------------------------------------------------------------------


def pairwise_sum(values: list[float]) -> float:
    """Sum of halves, recursively; blocks of PAIRWISE_BLOCK are summed one by one."""
    count = len(values)
    if count <= PAIRWISE_BLOCK:
        total = 0.0
        for value in values:
            total += value
        return total
    middle = count // 2
    return pairwise_sum(values[:middle]) + pairwise_sum(values[middle:])


def kahan_sum(values: list[float]) -> float:
    total = compensation = 0.0
    for value in values:
        corrected = value - compensation
        step = total + corrected
        compensation = (step - total) - corrected
        total = step
    return total


def naive_sum(values: list[float]) -> float:
    total = 0.0
    for value in values:
        total += value
    return total


FOLDS: dict[str, Callable[[list[float]], float]] = {"naive": naive_sum, "pairwise": pairwise_sum, "kahan": kahan_sum}


def combine(order: str, values: list[float]) -> float:
    """Join the sums of the parts in the order of the parts, in the same manner as inside a part."""
    return FOLDS[order](values)


class Accumulator:
    """A running sum of the terms of one part. `naive` and `kahan` keep one value across portions."""

    def __init__(self, order: str) -> None:
        self.order = order
        self.total = 0.0
        self.compensation = 0.0
        self.stack: list[tuple[int, float]] = []  # pairwise: partial sums of 1, 2, 4, … portions

    def add(self, terms: list[float]) -> None:
        if self.order == "naive":
            total = self.total
            for term in terms:
                total += term
            self.total = total
        elif self.order == "kahan":
            total, compensation = self.total, self.compensation
            for term in terms:
                corrected = term - compensation
                step = total + corrected
                compensation = (step - total) - corrected
                total = step
            self.total, self.compensation = total, compensation
        else:
            level, value = 0, pairwise_sum(terms)
            while self.stack and self.stack[-1][0] == level:
                value = self.stack.pop()[1] + value
                level += 1
            self.stack.append((level, value))

    def result(self) -> float:
        if self.order != "pairwise":
            return self.total
        total = 0.0
        for _, value in reversed(self.stack):
            total = value + total
        return total


# --- the terms of a part ------------------------------------------------------------------------------


def terms(spec: Spec, lo: int, hi: int) -> list[float]:
    """Weighted values of the nodes lo ≤ i < hi; the sum of all of them times `scale` is the integral.

    midpoint: nodes (i+½)h, weight 1; trapezoid: nodes ih, weight 1 (½ at the ends); Simpson: nodes ih,
    weights 1, 4, 2, 4, …, 4, 1. The right end (i = n) belongs to `terms_of_end`.
    """
    base, peak, a, h = spec.base, spec.peak, spec.a, spec.h
    sin = math.sin
    shift = 0.5 if spec.method == "midpoint" else 0.0
    values = [base + peak * sin(K * (a + (i + shift) * h)) ** 2 for i in range(lo, hi)]
    if spec.skew:
        for i in range(lo, hi):
            for _ in range(spec.skew * i // spec.n):
                sin(K * (a + (i + shift) * h))  # the same value again: only the cost grows along the interval
    if spec.method == "trapezoid":
        if lo == 0 and values:
            values[0] *= 0.5
    elif spec.method == "simpson":
        values = [value * (4.0 if (lo + offset) & 1 else 2.0) for offset, value in enumerate(values)]
        if lo == 0 and values:
            values[0] *= 0.5
    return values


def terms_of_end(spec: Spec) -> list[float]:
    """The node i = n, only in the last part: trapezoid ½·λ(b), Simpson 1·λ(b), midpoint has none."""
    if spec.method == "midpoint":
        return []
    last = intensity(spec.b, spec.base, spec.peak)
    return [last * 0.5] if spec.method == "trapezoid" else [last]


def scale(spec: Spec) -> float:
    return spec.h / 3 if spec.method == "simpson" else spec.h


def sum_of_terms(spec: Spec) -> float:
    """The whole integral in this process: the sequential run that the parallel one is compared with."""
    accumulator = Accumulator(spec.order)
    for lo in range(0, spec.n, spec.portion):
        accumulator.add(terms(spec, lo, min(lo + spec.portion, spec.n)))
    accumulator.add(terms_of_end(spec))
    return accumulator.result() * scale(spec)
