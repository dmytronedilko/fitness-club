"""Д1.1 and Д1.5: time rules as pure functions, with the boundary cases of the C06 card."""

from datetime import UTC, date, datetime, timedelta

import pytest

from fitclub.domain import time_rules as t

KYIV = "Europe/Kyiv"


def at(text: str) -> datetime:
    return datetime.fromisoformat(text)


@pytest.mark.parametrize(
    ("now", "valid"),
    [
        ("2026-12-17T10:00:00Z", True),
        ("2026-12-17T10:14:59.999999Z", True),
        ("2026-12-17T10:15:00Z", False),  # [offered_at, expires_at): the end is excluded
        ("2026-12-17T10:15:00.000001Z", False),
    ],
)
def test_an_offer_lasts_15_minutes(now, valid):
    expires = t.offer_expires_at(at("2026-12-17T10:00:00Z"))
    assert t.offer_is_valid(at(now), expires) is valid


@pytest.mark.parametrize(
    "offered_at",
    [
        "2026-03-29T02:50:00+02:00",  # clocks jump 03:00 -> 04:00 in Kyiv
        "2026-10-25T03:50:00+03:00",  # clocks fall back 04:00 -> 03:00 in Kyiv
    ],
)
def test_an_offer_lasts_15_real_minutes_across_a_dst_change(offered_at):
    start = at(offered_at)
    assert t.offer_expires_at(start) - start.astimezone(UTC) == timedelta(minutes=15)


@pytest.mark.parametrize(
    ("moment", "valid"),
    [
        # winter, UTC+2: the last valid day ends at 22:00 UTC
        ("2026-12-31T21:59:59Z", True),
        ("2026-12-31T22:00:00Z", False),
        ("2026-12-31T23:59:59+02:00", True),
        ("2027-01-01T00:00:00+02:00", False),
    ],
)
def test_membership_ends_at_local_midnight_in_winter(moment, valid):
    assert t.membership_valid(at(moment), date(2026, 12, 31), KYIV) is valid


@pytest.mark.parametrize(
    ("moment", "valid"),
    [("2026-06-30T20:59:59Z", True), ("2026-06-30T21:00:00Z", False)],  # summer, UTC+3
)
def test_membership_ends_at_local_midnight_in_summer(moment, valid):
    assert t.membership_valid(at(moment), date(2026, 6, 30), KYIV) is valid


@pytest.mark.parametrize(
    ("day", "hours"),
    [(date(2026, 3, 29), 23), (date(2026, 10, 25), 25), (date(2026, 12, 17), 24)],
)
def test_the_last_valid_day_has_its_real_length(day, hours):
    length = t.membership_ends_at(day, KYIV) - t.membership_ends_at(day - timedelta(days=1), KYIV)
    assert length == timedelta(hours=hours)


def test_the_zone_of_the_club_decides():
    moment = at("2026-12-31T22:30:00Z")
    assert not t.membership_valid(moment, date(2026, 12, 31), KYIV)
    assert t.membership_valid(moment, date(2026, 12, 31), "Europe/London")


@pytest.mark.parametrize(
    ("now", "started"),
    [("2026-09-28T09:59:59Z", False), ("2026-09-28T10:00:00Z", True), ("2026-09-28T10:00:01Z", True)],
)
def test_enrollment_closes_at_the_start(now, started):
    assert t.has_started(at(now), at("2026-09-28T13:00:00+03:00")) is started


def test_moments_are_compared_as_moments_not_as_text():
    kyiv, utc = "2026-09-28T13:00:00+03:00", "2026-09-28T10:00:00Z"
    assert kyiv != utc
    assert t.has_started(at(kyiv), at(utc))
    assert not t.offer_is_valid(at(kyiv), at(utc))


@pytest.mark.parametrize(
    "call",
    [
        lambda naive, aware: t.has_started(naive, aware),
        lambda naive, aware: t.offer_is_valid(aware, naive),
        lambda naive, aware: t.offer_expires_at(naive),
        lambda naive, aware: t.membership_valid(naive, date(2026, 12, 31), KYIV),
    ],
)
def test_a_moment_without_a_zone_is_refused(call):
    with pytest.raises(ValueError, match="time zone"):
        call(datetime(2026, 12, 17, 10, 0), datetime(2026, 12, 17, 10, 0, tzinfo=UTC))
