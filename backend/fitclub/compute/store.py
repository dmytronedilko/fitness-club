"""Database side of the turnstile. The same statements in two forms: for worker threads (sync
psycopg) and for worker coroutines (async psycopg). Decisions live in fitclub.domain.turnstile."""

import asyncio
import time

from psycopg import AsyncConnection, Connection

from ..domain import turnstile as rules
from ..domain.turnstile import Job, State

MARK_PROCESSING = "UPDATE entry_request SET state = 'processing' WHERE entry_id = %s"
READ_PASS = "SELECT entries_left FROM club_pass WHERE member_id = %s"
FINISH = "UPDATE entry_request SET state = %s, reason = %s, finished_at = clock_timestamp() WHERE entry_id = %s"
FAIL = """UPDATE entry_request SET state = 'failed', reason = %s, finished_at = clock_timestamp()
           WHERE entry_id = %s AND state IN ('queued', 'processing')"""
READ_LOAD = "SELECT capacity, inside, guarded FROM club_load WHERE club_id = %s"
# NO KEY: a plain FOR UPDATE would also block the foreign-key check of every INSERT into
# entry_request for this club, so the critical section would hold up accepting new requests.
LOCK_LOAD = READ_LOAD + " FOR NO KEY UPDATE"
DEBIT = "UPDATE club_pass SET entries_left = entries_left - 1 WHERE member_id = %s AND entries_left > 0 RETURNING 1"
MOVE = "UPDATE club_load SET inside = inside + %s WHERE club_id = %s"
RECORD = "INSERT INTO visit_ledger (entry_id, member_id, club_id, direction) VALUES (%s, %s, %s, %s)"


def apply(conn: Connection, job: Job, unprotected_mode: bool, race_window_s: float) -> State:
    """Check the resource and change it. Returns the terminal state, already committed.

    The critical section is one transaction that starts by locking the row of the club, so the
    check and the change cannot interleave with another worker. Only a club marked as unguarded,
    and only with RESOURCE_MODE=unprotected, takes the broken path: it reads without the lock and
    writes later.
    """
    stale = None
    if unprotected_mode:
        row = conn.execute(READ_LOAD, (job.club_id,)).fetchone()
        conn.commit()
        if not row[2]:
            stale = row
            time.sleep(race_window_s)

    with conn.transaction():
        if stale is None:
            capacity, inside, _ = conn.execute(LOCK_LOAD, (job.club_id,)).fetchone()
        else:
            capacity, inside, _ = stale
        reason = rules.occupancy_refusal(job.direction, capacity, inside)
        if reason is None and job.direction is rules.Direction.IN:
            if conn.execute(DEBIT, (job.member_id,)).fetchone() is None:
                reason = rules.NO_VISITS_LEFT
        if reason is not None:
            conn.execute(FINISH, (State.REJECTED, reason, job.entry_id))
            return State.REJECTED
        conn.execute(MOVE, (rules.delta(job.direction), job.club_id))
        conn.execute(RECORD, (job.entry_id, job.member_id, job.club_id, job.direction))
        conn.execute(FINISH, (State.DONE, None, job.entry_id))
        return State.DONE


async def apply_async(conn: AsyncConnection, job: Job, unprotected_mode: bool, race_window_s: float) -> State:
    """`apply` for a coroutine. The pool hands out connections with dict rows."""
    stale = None
    if unprotected_mode:
        row = await (await conn.execute(READ_LOAD, (job.club_id,))).fetchone()
        await conn.commit()
        if not row["guarded"]:
            stale = row
            await asyncio.sleep(race_window_s)

    async with conn.transaction():
        row = stale or await (await conn.execute(LOCK_LOAD, (job.club_id,))).fetchone()
        reason = rules.occupancy_refusal(job.direction, row["capacity"], row["inside"])
        if reason is None and job.direction is rules.Direction.IN:
            if await (await conn.execute(DEBIT, (job.member_id,))).fetchone() is None:
                reason = rules.NO_VISITS_LEFT
        if reason is not None:
            await conn.execute(FINISH, (State.REJECTED, reason, job.entry_id))
            return State.REJECTED
        await conn.execute(MOVE, (rules.delta(job.direction), job.club_id))
        await conn.execute(RECORD, (job.entry_id, job.member_id, job.club_id, job.direction))
        await conn.execute(FINISH, (State.DONE, None, job.entry_id))
        return State.DONE
