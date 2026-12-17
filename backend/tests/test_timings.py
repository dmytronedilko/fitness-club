"""Monotonic marks of a request and the percentiles of /metrics (О1.5)."""

from fitclub.compute.timings import INTERVALS, Timings


class Clock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def test_the_four_marks_give_the_four_intervals():
    clock = Clock()
    t = Timings(clock)
    t.accepted("e1", clock.now)
    clock.now += 0.5
    t.started("e1")
    clock.now += 0.25
    t.finished("e1")
    clock.now += 2
    t.delivered("e1")
    assert t.of("e1") == {
        "queue_wait_ms": 500.0,
        "processing_ms": 250.0,
        "total_ms": 750.0,
        "delivery_wait_ms": 2000.0,
    }


def test_there_is_no_delivery_mark_before_the_result_is_read():
    clock = Clock()
    t = Timings(clock)
    t.accepted("e1", clock.now)
    t.started("e1")
    t.finished("e1")
    clock.now += 60
    assert t.of("e1")["delivery_wait_ms"] is None
    assert t.summary()["delivery_wait"]["count"] == 0


def test_only_the_first_delivery_counts():
    clock = Clock()
    t = Timings(clock)
    t.accepted("e1", clock.now)
    t.started("e1")
    t.finished("e1")
    clock.now += 1
    t.delivered("e1")
    clock.now += 5
    t.delivered("e1")
    assert t.of("e1")["delivery_wait_ms"] == 1000.0
    assert t.summary()["delivery_wait"]["count"] == 1


def test_marks_cannot_be_taken_out_of_order():
    t = Timings(Clock())
    t.accepted("e1", 100.0)
    t.finished("e1")  # not started yet
    t.delivered("e1")  # not finished yet
    assert t.of("e1") == {"queue_wait_ms": None, "processing_ms": None, "total_ms": None, "delivery_wait_ms": None}


def test_a_final_state_is_not_shown_until_the_finish_is_marked():
    t = Timings(Clock())
    t.accepted("e1", 100.0)
    t.started("e1")
    assert not t.publishable("e1")
    t.finished("e1")
    assert t.publishable("e1")


def test_a_request_of_another_process_has_no_marks():
    t = Timings(Clock())
    assert t.of("unknown") is None
    assert t.publishable("unknown")


def test_percentiles_name_their_interval_and_sample():
    clock = Clock()
    t = Timings(clock)
    for i in range(1, 101):
        t.accepted(f"e{i}", clock.now)
        clock.now += i / 1000
        t.started(f"e{i}")
        t.finished(f"e{i}")
    summary = t.summary()
    assert "most recent" in summary["sample"]
    assert set(INTERVALS) <= set(summary)
    wait = summary["queue_wait"]
    assert wait["interval"] == INTERVALS["queue_wait"]
    assert wait["count"] == 100
    assert wait["p50"] == 50.5
    assert wait["p50"] < wait["p95"] < wait["p99"] <= 100
