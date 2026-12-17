"""The integral, the histogram and the no-show forecast in real processes."""

import time

import pytest

from fitclub.compute import histogram, integral, integrate, noshow
from fitclub.compute.integral import Spec

A, B = 30.0, 90.0


def plan(workers=1, mode="local", distribution="static", **more) -> integrate.Plan:
    fields = {"a": 0.0, "b": 16.0, "n": 400_000, "method": "midpoint", "order": "pairwise"} | more
    return integrate.Plan(Spec(base=A, peak=B, **fields), workers, mode, distribution)


@pytest.mark.parametrize("workers", [1, 2, 4])
@pytest.mark.parametrize("distribution", ["static", "dynamic"])
def test_the_result_matches_the_reference_for_every_number_of_processes(workers, distribution):
    result = integrate.integrate(plan(workers, distribution=distribution))
    assert result["within_tolerance"]
    assert result["value"] == pytest.approx(1200.0, rel=1e-12)
    assert result["workers"] == workers and len(result["busy"]) == workers
    assert sum(item["chunks"] for item in result["busy"]) == (workers if distribution == "static" else workers * 16)


@pytest.mark.parametrize("method", integral.METHODS)
def test_every_rule_gives_the_same_value_for_one_and_four_processes(method):
    one = integrate.integrate(plan(1, method=method, a=0, b=7, n=40_000))
    four = integrate.integrate(plan(4, method=method, a=0, b=7, n=40_000))
    assert four["value"] == pytest.approx(one["value"], rel=1e-13)
    assert four["within_tolerance"] and one["within_tolerance"]


def test_the_phases_add_up_to_about_the_whole_time():
    result = integrate.integrate(plan(2))
    parts = result["phases"]
    assert sum(parts.values()) == pytest.approx(result["wall_s"], abs=0.05)


def test_a_lock_keeps_the_shared_sum_and_no_lock_loses_updates():
    work = {"n": 200_000, "order": "naive", "portion": 1}
    protected = integrate.integrate(plan(4, "lock", **work))
    local = integrate.integrate(plan(4, "local", **work))
    unprotected = integrate.integrate(plan(4, "none", **work))
    assert protected["within_tolerance"] and local["within_tolerance"]
    assert abs(protected["lost_sum"]) < 1e-6
    assert unprotected["lost_sum"] > 1e-3  # many updates of a shared number are written over by others
    assert not unprotected["within_tolerance"]


def test_richardson_gains_two_orders_for_the_midpoint_rule_on_a_part_of_the_period():
    first = integrate.integrate(plan(2, a=0, b=5, n=100))
    second = integrate.integrate(plan(2, a=0, b=5, n=200))
    extrapolated = integrate.extrapolate(first, second, plan(2, a=0, b=5, n=100))
    assert extrapolated["error"] < second["error"] / 50


def test_a_cancelled_run_has_no_processes_after_a_moment_and_no_result():
    run = integrate.start(plan(4, n=400_000_000))
    time.sleep(0.5)
    assert run.active() == 4
    began = time.monotonic()
    run.cancel()
    assert integrate.finish(run=run, plan=plan(4, n=400_000_000), began=began) is None
    assert time.monotonic() - began < 1.0
    assert run.active() == 0


def test_a_failed_part_is_reported():
    broken = integrate.Plan(Spec(0, 16, 1000, "midpoint", "pairwise", A, B, portion=0), 1)  # range(…, step 0)
    with pytest.raises(RuntimeError, match="ValueError"):
        integrate.integrate(broken)


# --- the histogram ----------------------------------------------------------------------------------------


@pytest.mark.parametrize("workers", [1, 2, 4])
def test_the_parallel_histogram_equals_the_sequential_one(workers):
    counts, minutes = histogram.sequential("generated", 60_000, 15, seed=5)
    result = histogram.histogram("generated", 60_000, 15, workers, seed=5)
    assert {row["from"]: row["count"] for row in result["histogram"]} == counts
    assert result["minutes_sum"] == minutes and result["total"] == 60_000


def test_stays_do_not_depend_on_the_number_of_processes_or_the_neighbours():
    assert [histogram.stay_minutes(3, i) for i in range(5)] == [histogram.stay_minutes(3, i) for i in range(5)]
    assert histogram.stay_minutes(3, 0) != histogram.stay_minutes(4, 0) or histogram.stay_minutes(
        3, 1
    ) != histogram.stay_minutes(4, 1)
    typical = sorted(histogram.stay_minutes(1, i) for i in range(20_001))[10_000]
    assert 55 <= typical <= 75  # the median is about an hour


def test_the_histogram_of_given_stays():
    stays = [10, 14, 15, 29, 30, 61, 61]
    result = histogram.histogram("ledger", len(stays), 15, 2, values=stays)
    assert [(row["from"], row["count"]) for row in result["histogram"]] == [(0, 2), (15, 2), (30, 1), (60, 2)]


# --- no-shows ---------------------------------------------------------------------------------------------

SCHEDULE = [
    {"class_id": "a", "title": "A", "starts_at": "t", "capacity": 12, "bookings": 12},
    {"class_id": "b", "title": "B", "starts_at": "t", "capacity": 40, "bookings": 40},
]


def test_the_forecast_does_not_depend_on_the_number_of_processes():
    answers = [noshow.forecast(SCHEDULE, 0.12, 10_000, workers, seed=9) for workers in (1, 2, 4)]
    assert answers[0]["classes"] == answers[1]["classes"] == answers[2]["classes"]
    assert answers[0]["total"] == answers[2]["total"]


def test_the_forecast_is_close_to_the_exact_values():
    answer = noshow.forecast(SCHEDULE, 0.12, 40_000, 2, seed=9)
    for row in answer["classes"]:
        assert row["no_shows"]["error"] < 5 * row["no_shows"]["exact_stderr"]
        assert row["free_place"]["estimate"] == pytest.approx(row["free_place"]["exact"], abs=0.01)
    assert answer["total"]["exact_mean"] == pytest.approx(52 * 0.12)


def test_another_seed_gives_another_forecast():
    first = noshow.forecast(SCHEDULE, 0.12, 5_000, 1, seed=1)
    second = noshow.forecast(SCHEDULE, 0.12, 5_000, 1, seed=2)
    assert first["total"]["mean"] != second["total"]["mean"]
