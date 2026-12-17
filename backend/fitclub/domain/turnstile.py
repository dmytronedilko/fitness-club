"""States of a turnstile request and the rule of the shared resource. Pure code: no I/O, no clock."""

from dataclasses import dataclass
from enum import StrEnum


class State(StrEnum):
    QUEUED = "queued"
    PROCESSING = "processing"
    DONE = "done"
    REJECTED = "rejected"  # refused by a rule of the domain
    FAILED = "failed"  # processing itself went wrong


TERMINAL = frozenset({State.DONE, State.REJECTED, State.FAILED})


class Direction(StrEnum):
    IN = "in"
    OUT = "out"


@dataclass(frozen=True)
class Job:
    entry_id: str
    member_id: str
    club_id: str
    direction: Direction


UNKNOWN_MEMBER = "unknown-member"
NO_VISITS_LEFT = "no-visits-left"
CLUB_FULL = "club-full"
CLUB_EMPTY = "club-empty"


def membership_refusal(direction: Direction, entries_left: int | None) -> str | None:
    """Verdict of the slow membership check. Leaving the club needs no visits on the pass."""
    if direction is Direction.OUT:
        return None
    if entries_left is None:
        return UNKNOWN_MEMBER
    if entries_left <= 0:
        return NO_VISITS_LEFT
    return None


def occupancy_refusal(direction: Direction, capacity: int, inside: int) -> str | None:
    """May one more person pass in this direction? The invariant is 0 <= inside <= capacity."""
    if direction is Direction.IN:
        return CLUB_FULL if inside >= capacity else None
    return CLUB_EMPTY if inside <= 0 else None


def delta(direction: Direction) -> int:
    return 1 if direction is Direction.IN else -1
