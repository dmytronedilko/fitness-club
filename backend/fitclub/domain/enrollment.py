"""States of an enrollment and the decision of the main operation. Pure code: no I/O, no clock."""

from dataclasses import dataclass
from enum import StrEnum


class Status(StrEnum):
    WAITING = "waiting"
    OFFERED = "offered"
    ENROLLED = "enrolled"
    EXPIRED = "expired"
    CANCELLED = "cancelled"


class Payment(StrEnum):
    MEMBERSHIP = "membership"
    SINGLE = "single"


class OnFull(StrEnum):
    REJECT = "reject"
    WAITLIST = "waitlist"


ACTIVE = frozenset({Status.WAITING, Status.OFFERED, Status.ENROLLED})

TRANSITIONS: dict[Status, frozenset[Status]] = {
    Status.WAITING: frozenset({Status.OFFERED, Status.CANCELLED}),
    Status.OFFERED: frozenset({Status.ENROLLED, Status.EXPIRED, Status.CANCELLED}),
    Status.ENROLLED: frozenset({Status.CANCELLED}),
    Status.EXPIRED: frozenset(),
    Status.CANCELLED: frozenset(),
}


def can_transition(current: Status, target: Status) -> bool:
    return target in TRANSITIONS[current]


@dataclass(frozen=True)
class Seats:
    """What the decision needs to know about a class, read under the lock of its row."""

    capacity: int
    enrolled: int
    offered: int
    waiting: int

    needed: int = 1  # seats the newcomer asks for: 1, or 2 for a paired enrollment

    @property
    def free(self) -> int:
        """Seats a newcomer may take now.

        An offered seat is reserved for its addressee, and while anybody waits, a free seat belongs
        to the head of the queue, so a newcomer cannot overtake the queue.
        """
        if self.waiting:
            return 0
        return max(self.capacity - self.enrolled - self.offered, 0)


def decide(seats: Seats, on_full: OnFull) -> Status | None:
    """Status of the new enrollment, or None when there is no seat and the user will not wait.

    A paired enrollment needs two seats at once: with one free seat it waits (or is refused), it does not take half.
    """
    if seats.free >= seats.needed:
        return Status.ENROLLED
    if on_full is OnFull.WAITLIST:
        return Status.WAITING
    return None


def price_kopecks(payment: Payment, class_price_kopecks: int) -> int:
    """A membership visit costs a class credit and no money; a single visit costs the class price."""
    return 0 if payment is Payment.MEMBERSHIP else class_price_kopecks
