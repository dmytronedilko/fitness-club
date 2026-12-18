"""Columns of the FitClub data for tools/generator/dpc (--extend). Only the supplied `rnd` is used: the data must be reproducible."""

import random
from datetime import UTC, datetime, timedelta
from typing import Any

# hours 7..21 of the club day; the evening is the busiest
HOURS = list(range(7, 22))
HOUR_WEIGHTS = [3, 4, 4, 3, 2, 2, 3, 4, 5, 8, 9, 8, 5, 3, 2]
FIRST_DAY = datetime(2026, 9, 1, tzinfo=UTC)
DAYS = 90


def member_id(_n: int, rnd: random.Random, _row: dict[str, Any]) -> str:
    return f"m-{rnd.randrange(1, 20001):05d}"


def visit_start(_n: int, rnd: random.Random, _row: dict[str, Any]) -> datetime:
    """Start of a visit as the wall clock of the club (stored with the UTC label, see the README)."""
    hour = rnd.choices(HOURS, HOUR_WEIGHTS)[0]
    return FIRST_DAY + timedelta(days=rnd.randrange(DAYS), hours=hour, minutes=rnd.randrange(60))


def visit_minutes(_n: int, rnd: random.Random, _row: dict[str, Any]) -> int:
    return rnd.choices([45, 60, 90], [3, 5, 2])[0]
