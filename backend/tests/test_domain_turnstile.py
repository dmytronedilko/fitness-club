"""Rules of the turnstile: who is refused and why (О1.1, О1.4). Pure code, no stand needed."""

import pytest

from fitclub.domain import turnstile as t


@pytest.mark.parametrize(
    ("direction", "left", "expected"),
    [
        (t.Direction.IN, None, t.UNKNOWN_MEMBER),
        (t.Direction.IN, 0, t.NO_VISITS_LEFT),
        (t.Direction.IN, 1, None),
        (t.Direction.OUT, None, None),
        (t.Direction.OUT, 0, None),
    ],
)
def test_membership_check(direction, left, expected):
    assert t.membership_refusal(direction, left) == expected


@pytest.mark.parametrize(
    ("direction", "capacity", "inside", "expected"),
    [
        (t.Direction.IN, 80, 0, None),
        (t.Direction.IN, 80, 79, None),
        (t.Direction.IN, 80, 80, t.CLUB_FULL),
        (t.Direction.IN, 80, 81, t.CLUB_FULL),
        (t.Direction.OUT, 80, 0, t.CLUB_EMPTY),
        (t.Direction.OUT, 80, 1, None),
        (t.Direction.OUT, 80, 80, None),
    ],
)
def test_occupancy_check(direction, capacity, inside, expected):
    assert t.occupancy_refusal(direction, capacity, inside) == expected


@pytest.mark.parametrize("capacity", [1, 2, 7])
def test_any_sequence_of_allowed_passes_keeps_the_invariant(capacity):
    inside = 0
    pattern = [t.Direction.IN] * (capacity + 3) + [t.Direction.OUT] * (capacity + 3)
    for direction in pattern * 3:
        if t.occupancy_refusal(direction, capacity, inside) is None:
            inside += t.delta(direction)
        assert 0 <= inside <= capacity


def test_terminal_states():
    assert {s.value for s in t.TERMINAL} == {"done", "rejected", "failed"}
    assert t.State.QUEUED not in t.TERMINAL
    assert t.State.PROCESSING not in t.TERMINAL
