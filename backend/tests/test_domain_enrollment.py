"""О1.1: states, transitions and the decision of the main operation."""

from itertools import product

import pytest

from fitclub.domain.enrollment import (
    ACTIVE,
    OnFull,
    Payment,
    Seats,
    Status,
    can_transition,
    decide,
    price_kopecks,
)

WAITING, OFFERED, ENROLLED = Status.WAITING, Status.OFFERED, Status.ENROLLED
EXPIRED, CANCELLED = Status.EXPIRED, Status.CANCELLED
ALLOWED = {
    (WAITING, OFFERED),
    (OFFERED, ENROLLED),
    (OFFERED, EXPIRED),
    (WAITING, CANCELLED),
    (OFFERED, CANCELLED),
    (ENROLLED, CANCELLED),
}


@pytest.mark.parametrize(("current", "target"), list(product(Status, Status)))
def test_exactly_the_transitions_of_the_card_are_allowed(current, target):
    assert can_transition(current, target) is ((current, target) in ALLOWED)


def test_active_states_are_the_ones_that_can_still_be_cancelled():
    assert ACTIVE == {s for s in Status if can_transition(s, CANCELLED)}


@pytest.mark.parametrize(
    ("seats", "on_full", "expected"),
    [
        (Seats(capacity=1, enrolled=0, offered=0, waiting=0), OnFull.REJECT, ENROLLED),
        (Seats(capacity=10, enrolled=9, offered=0, waiting=0), OnFull.REJECT, ENROLLED),
        (Seats(capacity=1, enrolled=1, offered=0, waiting=0), OnFull.REJECT, None),
        (Seats(capacity=1, enrolled=1, offered=0, waiting=0), OnFull.WAITLIST, WAITING),
        # an offered seat is reserved for its addressee
        (Seats(capacity=2, enrolled=1, offered=1, waiting=0), OnFull.REJECT, None),
        (Seats(capacity=2, enrolled=1, offered=1, waiting=0), OnFull.WAITLIST, WAITING),
        # a free seat with a non-empty queue belongs to the head of the queue
        (Seats(capacity=2, enrolled=1, offered=0, waiting=3), OnFull.REJECT, None),
        (Seats(capacity=2, enrolled=1, offered=0, waiting=3), OnFull.WAITLIST, WAITING),
        # asking for the waiting list does not queue anybody while there is a seat
        (Seats(capacity=2, enrolled=1, offered=0, waiting=0), OnFull.WAITLIST, ENROLLED),
    ],
)
def test_decision(seats, on_full, expected):
    assert decide(seats, on_full) is expected


@pytest.mark.parametrize(
    ("capacity", "enrolled", "offered", "waiting"),
    [c for c in product(range(1, 5), range(5), range(3), range(3)) if c[1] <= c[0]],
)
def test_a_newcomer_is_never_enrolled_beyond_capacity(capacity, enrolled, offered, waiting):
    for on_full in OnFull:
        if decide(Seats(capacity, enrolled, offered, waiting), on_full) is ENROLLED:
            assert enrolled + offered + 1 <= capacity
            assert waiting == 0


@pytest.mark.parametrize(
    ("payment", "class_price", "expected"),
    [(Payment.SINGLE, 25_000, 25_000), (Payment.SINGLE, 0, 0), (Payment.MEMBERSHIP, 25_000, 0)],
)
def test_price_in_kopecks(payment, class_price, expected):
    result = price_kopecks(payment, class_price)
    assert result == expected
    assert type(result) is int
