"""The feed of notifications of one user (Web lab 5, О5.2, О5.3, Д5.8).

A notification is a row of `notifications` with a position that grows by one for the user. The row and the
outbox event `notification.created` that carries it to the gateways are written by ONE transaction (the
handler's), so a notification that exists is always on its way to the browser, and one that does not
exist is never sent. The same row is the history: a client that missed the push reads it from here.
"""

from datetime import datetime
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from ..platform import config, outbox

PAGE_LIMIT = 100


async def append(
    conn: AsyncConnection, user_id: str, kind: str, payload: dict[str, Any], source_event_id: str
) -> int | None:
    """Write a notification and its outbox event. Returns the position, or None if there is nothing to write.

    Nothing is written for a user that does not exist any more, and a second call for the same
    (event, kind, user) writes nothing, so a repeated handler leaves no hole in the positions.
    """
    seen = await conn.execute(
        "SELECT 1 FROM notifications WHERE source_event_id = %s AND kind = %s AND user_id = %s",
        (source_event_id, kind, user_id),
    )
    if await seen.fetchone() is not None:
        return None
    # The row of the counter is locked until the commit: the next notification of this user waits here.
    counter = await (
        await conn.execute(
            """INSERT INTO notification_feed (user_id, last_pos)
               SELECT id, 1 FROM app_user WHERE id = %s
               ON CONFLICT (user_id) DO UPDATE SET last_pos = notification_feed.last_pos + 1
               RETURNING last_pos""",
            (user_id,),
        )
    ).fetchone()
    if counter is None:
        return None
    pos = counter["last_pos"]
    row = await (
        await conn.execute(
            """INSERT INTO notifications (user_id, kind, payload, source_event_id, pos)
               VALUES (%s, %s, %s, %s, %s) RETURNING id, created_at""",
            (user_id, kind, Jsonb(payload), source_event_id, pos),
        )
    ).fetchone()
    await outbox.add(
        conn,
        "notification.created",
        user_id,
        pos,
        {
            "user_id": user_id,
            "pos": pos,
            "kind": kind,
            "payload": payload,
            "created_at": row["created_at"].isoformat(),
        },
    )
    return pos


def item(row: dict[str, Any]) -> dict[str, Any]:
    created: datetime = row["created_at"]
    return {"pos": row["pos"], "kind": row["kind"], "payload": row["payload"], "created_at": created.isoformat()}


async def head(conn: AsyncConnection, user_id: str) -> int:
    row = await (await conn.execute("SELECT last_pos FROM notification_feed WHERE user_id = %s", (user_id,))).fetchone()
    return row["last_pos"] if row else 0


async def purged(conn: AsyncConnection, user_id: str) -> int:
    row = await (
        await conn.execute("SELECT purged_pos FROM notification_feed WHERE user_id = %s", (user_id,))
    ).fetchone()
    return row["purged_pos"] if row else 0


async def after(conn: AsyncConnection, user_id: str, cursor: int, limit: int = PAGE_LIMIT) -> list[dict[str, Any]]:
    """Notifications with a position greater than `cursor`, oldest first."""
    rows = await (
        await conn.execute(
            """SELECT pos, kind, payload, created_at FROM notifications
                WHERE user_id = %s AND pos > %s ORDER BY pos LIMIT %s""",
            (user_id, cursor, limit),
        )
    ).fetchall()
    return [item(row) for row in rows]


async def latest(conn: AsyncConnection, user_id: str, limit: int = PAGE_LIMIT) -> list[dict[str, Any]]:
    """The newest `limit` notifications, oldest first: the picture of a client that has no cursor yet."""
    rows = await (
        await conn.execute(
            """SELECT pos, kind, payload, created_at FROM
                 (SELECT pos, kind, payload, created_at FROM notifications
                   WHERE user_id = %s ORDER BY pos DESC LIMIT %s) newest
               ORDER BY pos""",
            (user_id, limit),
        )
    ).fetchall()
    return [item(row) for row in rows]


async def purge(conn: AsyncConnection) -> int:
    """Remove notifications older than the retention and remember the largest removed position (Д5.8)."""
    row = await (
        await conn.execute(
            """WITH old AS (
                 DELETE FROM notifications WHERE created_at < now() - make_interval(secs => %s)
                 RETURNING user_id, pos),
               top AS (SELECT user_id, max(pos) AS pos FROM old GROUP BY user_id),
               moved AS (
                 UPDATE notification_feed f SET purged_pos = greatest(f.purged_pos, top.pos)
                   FROM top WHERE f.user_id = top.user_id RETURNING 1)
               SELECT count(*) AS removed FROM old""",
            (config.NOTIFICATION_RETENTION_S,),
        )
    ).fetchone()
    return row["removed"]
