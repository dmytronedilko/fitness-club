"""The integral of the intensity of visitors: reference, rules, orders of summation, split, bounds."""

import math

import pytest

from fitclub.compute import integral
from fitclub.compute.integral import Accumulator, Spec

A, B = 30.0, 90.0


def spec(a=0.0, b=16.0, n=64, method="midpoint", order="pairwise", **more) -> Spec:
    return Spec(a, b, n, method, order, A, B, **more)


def relative_error(s: Spec) -> float:
    exact = integral.reference(s.a, s.b, A, B)
    return abs(integral.sum_of_terms(s) - exact) / abs(exact)


def test_the_antiderivative_has_the_intensity_as_derivative():
    for t in (0.0, 1.5, 4.0, 8.0, 13.3, 16.0):
        step = 1e-5
        slope = (integral.antiderivative(t + step, A, B) - integral.antiderivative(t - step, A, B)) / (2 * step)
        assert slope == pytest.approx(integral.intensity(t, A, B), rel=1e-7)


def test_the_day_has_the_visitors_of_the_card():
    # (A + B/2)·16 = 1200 visitors per day for the defaults of the club
    assert integral.reference(0, 16, A, B) == pytest.approx(1200.0, abs=1e-9)


@pytest.mark.parametrize(
    ("method", "n"),
    [(m, n) for m in ("midpoint", "trapezoid") for n in (2, 4, 16, 1000)] + [("simpson", n) for n in (4, 16, 1000)],
)
def test_a_full_period_is_integrated_exactly_up_to_rounding(method, n):
    # λ is a trigonometric polynomial of the period 16: midpoint and trapezoid are exact on it for n >= 2.
    # Simpson is (4·T(n) − T(n/2)) / 3, so it needs n/2 >= 2.
    assert relative_error(spec(n=n, method=method)) < 1e-13


def test_simpson_with_two_parts_is_not_exact_on_a_period():
    assert relative_error(spec(n=2, method="simpson")) == pytest.approx(0.2)


def test_a_single_midpoint_is_not_exact():
    assert relative_error(spec(n=1)) > 0.1


@pytest.mark.parametrize(("method", "ratio"), [("midpoint", 4), ("trapezoid", 4), ("simpson", 16)])
def test_the_error_of_a_part_of_the_period_falls_with_the_order_of_the_rule(method, ratio):
    first = relative_error(spec(a=0, b=5, n=40, method=method))
    second = relative_error(spec(a=0, b=5, n=80, method=method))
    assert first / second == pytest.approx(ratio, rel=0.05)


@pytest.mark.parametrize("method", integral.METHODS)
@pytest.mark.parametrize("order", integral.ORDERS)
@pytest.mark.parametrize(("a", "b", "n"), [(0, 16, 1000), (0, 5, 50), (3, 11, 400), (0, 16, 100_002)])
def test_the_error_stays_within_the_tolerance(method, order, a, b, n):
    s = spec(a=a, b=b, n=n, method=method, order=order)
    assert relative_error(s) <= integral.tolerance(s)


def test_the_bound_of_the_method_is_an_upper_bound():
    for method in integral.METHODS:
        s = spec(a=0, b=5, n=40, method=method)
        exact = integral.reference(0, 5, A, B)
        actual = abs(integral.sum_of_terms(s) - exact)
        assert actual <= integral.method_error_bound(s)
        assert actual > integral.method_error_bound(s) / 20  # and not a useless one


@pytest.mark.parametrize("method", integral.METHODS)
@pytest.mark.parametrize("parts", [1, 2, 3, 4, 7, 16, 64])
def test_the_split_has_no_gaps_and_no_overlap(method, parts):
    s = spec(n=1000, method=method)
    ranges = integral.split(s.n, parts, s.align)
    assert ranges[0][0] == 0 and ranges[-1][1] == s.n
    assert all(ranges[k][1] == ranges[k + 1][0] for k in range(parts - 1))
    assert all(lo % s.align == 0 for lo, _ in ranges)
    assert sum(hi - lo for lo, hi in ranges) == s.n


def test_the_parts_add_up_to_the_whole_for_every_rule():
    for method in integral.METHODS:
        s = spec(a=1, b=9, n=1000, method=method, order="naive", portion=64)
        ranges = integral.split(s.n, 4, s.align)
        sums = []
        for index, (lo, hi) in enumerate(ranges):
            values = integral.terms(s, lo, hi)
            if index == len(ranges) - 1:
                values += integral.terms_of_end(s)
            sums.append(integral.naive_sum(values))
        joined = integral.combine("naive", sums) * integral.scale(s)
        assert joined == pytest.approx(integral.sum_of_terms(s), rel=1e-13)


def test_simpson_needs_the_weights_to_start_at_an_even_node():
    s = spec(n=8, method="simpson")
    assert integral.terms(s, 0, 8)[1] / integral.intensity(2.0, A, B) == pytest.approx(4.0)
    assert integral.terms(s, 2, 8)[0] / integral.intensity(4.0, A, B) == pytest.approx(2.0)


# --- the orders of summation ------------------------------------------------------------------------------


def hard_terms() -> list[float]:
    """One large number and a million small ones: the order of the sum decides what survives."""
    return [1e8] + [1e-8] * 1_000_000


def test_kahan_and_pairwise_beat_naive_on_terms_of_different_size():
    exact = math.fsum(hard_terms())
    errors = {order: abs(integral.FOLDS[order](hard_terms()) - exact) for order in integral.ORDERS}
    assert errors["kahan"] < errors["naive"] / 100
    assert errors["pairwise"] < errors["naive"] / 100


@pytest.mark.parametrize("order", integral.ORDERS)
def test_a_running_sum_over_portions_equals_one_sum_of_all_terms(order):
    values = [math.sin(i) ** 2 + 0.1 for i in range(10_000)]
    running = Accumulator(order)
    for start in range(0, len(values), 1024):
        running.add(values[start : start + 1024])
    whole = integral.FOLDS[order](values)
    if order == "pairwise":  # the same tree of additions would need the same blocks: only the error is the same
        assert running.result() == pytest.approx(whole, rel=1e-14)
    else:
        assert running.result() == whole


def test_the_order_of_the_parts_does_not_change_the_joined_sum():
    sums = [3.0, 1.5, 7.25, 0.125]
    for order in integral.ORDERS:
        assert integral.combine(order, sums) == 11.875
