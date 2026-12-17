"""Rules that depend on time. Every function gets the current moment as an argument and never
reads a clock. All moments are timezone-aware; intervals are half-open: [start, end)."""

from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

OFFER_TTL = timedelta(minutes=15)


def _aware(moment: datetime) -> datetime:
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("a moment must carry a time zone")
    # arithmetic and comparison are done in UTC: aware datetimes that share a ZoneInfo
    # are otherwise subtracted as wall-clock time, which is wrong across a DST change
    return moment.astimezone(UTC)


def has_started(now: datetime, starts_at: datetime) -> bool:
    """Enrollment is open on [.., starts_at): at the very moment of the start it is closed."""
    return _aware(now) >= _aware(starts_at)


def offer_expires_at(offered_at: datetime) -> datetime:
    """End (exclusive) of an offer: 15 real minutes later, whatever the wall clock does."""
    return _aware(offered_at) + OFFER_TTL


def offer_is_valid(now: datetime, expires_at: datetime) -> bool:
    """An offered seat can be accepted on [offered_at, expires_at)."""
    return _aware(now) < _aware(expires_at)


def membership_ends_at(valid_until: date, tz: str) -> datetime:
    """First moment at which the membership is no longer valid: local midnight after valid_until."""
    midnight = datetime.combine(valid_until + timedelta(days=1), time.min, tzinfo=ZoneInfo(tz))
    return midnight.astimezone(UTC)


def membership_valid(moment: datetime, valid_until: date, tz: str) -> bool:
    """The membership is valid to the end of the date valid_until, inclusive, in the club's zone."""
    return _aware(moment) < membership_ends_at(valid_until, tz)
