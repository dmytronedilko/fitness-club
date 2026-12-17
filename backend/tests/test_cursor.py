"""О1.5: the cursor is opaque, round-trips exactly and refuses anything else with a 400."""

import base64
from datetime import UTC, datetime

import pytest

from fitclub.platform.problems import Problem
from fitclub.web import cursor


def test_round_trip_keeps_microseconds():
    key = (datetime(2026, 12, 17, 10, 0, 0, 123456, tzinfo=UTC), "0b5c-42")
    assert cursor.decode(cursor.encode(*key)) == key


def b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).rstrip(b"=").decode()


@pytest.mark.parametrize(
    "value",
    [
        "",
        "2",
        "not a cursor",
        "курсор",
        b64("[]"),
        b64("null"),
        b64("42"),
        b64('["2026-12-17T10:00:00+00:00"]'),
        b64('["yesterday","x"]'),
        b64('["2026-12-17T10:00:00","x"]'),
        b64('["2026-12-17T10:00:00+00:00",5]'),
        b64('["2026-12-17T10:00:00+00:00","a b"]'),
        b64('{"page":2}'),
        cursor.encode(datetime(2026, 12, 17, tzinfo=UTC), "abc")[:-3],
        cursor.encode(datetime(2026, 12, 17, tzinfo=UTC), "abc") + "!",
    ],
)
def test_a_damaged_cursor_is_a_400(value):
    with pytest.raises(Problem) as caught:
        cursor.decode(value)
    assert caught.value.status == 400
    assert caught.value.slug == "invalid-cursor"
