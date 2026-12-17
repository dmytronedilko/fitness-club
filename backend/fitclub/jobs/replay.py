"""Replay events from quarantine (Д4.4): `python -m fitclub.jobs.replay [EVENT_ID ...]`.

An event goes back into the outbox with the SAME id and the same body, so the worker treats it as the event
it already knew: the mark "handler, event" decides whether anything is left to do. Without arguments every
quarantined event that has not been replayed is sent again.
"""

import asyncio
import sys

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from ..platform import db


async def replay_in(conn: AsyncConnection, event_ids: list[str]) -> int:
    """Put quarantined events back into the outbox (one transaction of the caller). Returns how many."""
    if event_ids:
        rows = await (
            await conn.execute(
                "SELECT event_id, topic, envelope FROM quarantine WHERE event_id = ANY(%s::uuid[]) FOR UPDATE",
                (event_ids,),
            )
        ).fetchall()
    else:
        rows = await (
            await conn.execute("SELECT event_id, topic, envelope FROM quarantine WHERE replayed_at IS NULL FOR UPDATE")
        ).fetchall()
    for row in rows:
        body = row["envelope"]
        subject = body.get("subject", str(row["event_id"]))
        await conn.execute(
            """INSERT INTO outbox (id, topic, message_key, type, entity_id, entity_version, envelope)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            (
                row["event_id"],
                row["topic"],
                subject,
                body.get("type", "unknown"),
                subject,
                body.get("entityversion", 1),
                Jsonb(body),
            ),
        )
        await conn.execute("UPDATE quarantine SET replayed_at = now() WHERE event_id = %s", (row["event_id"],))
    return len(rows)


async def replay(event_ids: list[str]) -> int:
    await db.open_pool()
    try:
        async with db.connection() as conn, conn.transaction():
            return await replay_in(conn, event_ids)
    finally:
        await db.close_pool()


if __name__ == "__main__":
    print(asyncio.run(replay(sys.argv[1:])), "event(s) sent again")
