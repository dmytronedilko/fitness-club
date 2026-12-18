"""The gateway closes its connections with 1012 slice by slice (lab 6, O6.3)."""

import asyncio
import time

from fitclub.realtime.hub import CLOSE_RESTART, Connection, Hub


def conn(user: str) -> Connection:
    from datetime import UTC, datetime, timedelta

    return Connection(user_id=user, session_ref="s-" + user, valid_until=datetime.now(UTC) + timedelta(hours=1))


def test_every_connection_gets_1012_but_not_in_the_same_moment():
    hub = Hub()
    conns = [conn(f"u{i}") for i in range(8)]
    for c in conns:
        hub.add(c)
    started = time.monotonic()
    closed = asyncio.run(hub.close_gradually(CLOSE_RESTART, "gateway restarts", over_s=0.4, step_s=0.1))
    assert closed == 8
    assert all(c.close_code == CLOSE_RESTART for c in conns)
    assert time.monotonic() - started >= 0.35  # spread over time, not one burst
