"""The rules of the load panel (DPC lab 5) that the batch panel and the stream job both follow."""

import json
from datetime import UTC, datetime, timedelta

import pytest
from conftest import REPO

from fitclub.compute.panel import build_panel, parse_time, window_starts

MIN = timedelta(minutes=1)
WIDTH = 15 * MIN


def at(text: str) -> datetime:
    return datetime.fromisoformat(text).astimezone(UTC)


def event(number: int, club: str, direction: str, when: str) -> dict:
    return {"event_id": f"e{number}", "member_id": "m", "club_id": club, "direction": direction, "event_time": when}


def test_an_event_on_the_end_of_a_window_belongs_to_the_next_window():
    last = window_starts(at("2026-10-12T08:14:59.999+00:00"), WIDTH, WIDTH)
    edge = window_starts(at("2026-10-12T08:15:00.000+00:00"), WIDTH, WIDTH)
    assert last == [at("2026-10-12T08:00:00+00:00")]
    assert edge == [at("2026-10-12T08:15:00+00:00")]


def test_a_sliding_window_holds_an_event_in_width_over_slide_windows():
    starts = window_starts(at("2026-10-12T08:17:00+00:00"), WIDTH, 5 * MIN)
    assert [s.strftime("%H:%M") for s in starts] == ["08:15", "08:10", "08:05"]


def test_the_control_set_of_the_course_kit_gives_its_four_windows():
    events = [json.loads(line) for line in (REPO / "analytics/gen/control.jsonl").read_text().splitlines()]
    expected = json.loads((REPO / "analytics/gen/control-expected.json").read_text())
    panel = build_panel(events, delay=5 * MIN, width=WIDTH)
    assert panel["windows"] == expected


def test_a_window_is_shown_only_after_the_watermark_has_passed_its_end():
    events = [event(1, "c", "in", "2026-10-12T08:00:00Z"), event(2, "c", "out", "2026-10-12T08:29:59.999Z")]
    # watermark 08:24:59.999: the window [08:00, 08:15) is finalized, [08:15, 08:30) is not
    panel = build_panel(events, delay=5 * MIN, width=WIDTH)
    assert [w["window_start"] for w in panel["windows"]] == ["2026-10-12T08:00:00.000Z"]
    tick = event(3, "tick", "tick", "2026-10-12T09:00:00Z")
    after = build_panel([*events, tick], delay=5 * MIN, width=WIDTH)
    assert [w["window_start"] for w in after["windows"]] == ["2026-10-12T08:00:00.000Z", "2026-10-12T08:15:00.000Z"]
    assert all(w["club_id"] != "tick" for w in after["windows"])


def test_a_repeated_event_id_counts_once_and_in_and_out_are_separate_counters():
    events = [
        event(1, "c", "in", "2026-10-12T08:01:00Z"),
        event(1, "c", "in", "2026-10-12T08:01:00Z"),
        event(2, "c", "in", "2026-10-12T08:02:00Z"),
        event(3, "c", "out", "2026-10-12T08:03:00Z"),
        event(4, "tick", "tick", "2026-10-12T09:00:00Z"),
    ]
    (window,) = build_panel(events, delay=5 * MIN, width=WIDTH)["windows"]
    assert (window["in"], window["out"]) == (2, 1)


def test_windows_follow_the_event_time_not_the_order_of_arrival():
    forward = [event(1, "c", "in", "2026-10-12T08:01:00Z"), event(2, "c", "in", "2026-10-12T08:16:00Z")]
    tick = event(3, "tick", "tick", "2026-10-12T10:00:00Z")
    assert build_panel([*forward, tick], delay=5 * MIN, width=WIDTH) == build_panel(
        [*reversed(forward), tick], delay=5 * MIN, width=WIDTH
    )


def test_every_counted_event_is_in_three_sliding_windows():
    events = [event(n, "c", "in", f"2026-10-12T08:{n:02d}:30Z") for n in range(1, 30)]
    events.append(event(99, "tick", "tick", "2026-10-12T12:00:00Z"))
    panel = build_panel(events, delay=5 * MIN, width=WIDTH, slide=5 * MIN)
    assert sum(w["in"] for w in panel["windows"]) == 3 * 29


@pytest.mark.parametrize("text", ["", "not a time", None, "2026-13-45T99:00:00Z"])
def test_a_bad_event_time_is_not_an_event(text):
    assert parse_time(text) is None
    assert (
        build_panel([{"event_id": "x", "club_id": "c", "direction": "in", "event_time": text}], delay=MIN, width=WIDTH)[
            "windows"
        ]
        == []
    )
