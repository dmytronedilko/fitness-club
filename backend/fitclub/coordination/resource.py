"""The resource of the seat allocator (DPC lab 6, O6.2): the tables `seat_generation`, `seat_assignment`,
`seat_history`, `seat_progress`.

Every operation is ONE transaction that checks the generation, makes the change and writes the history. The check is
here, not in the coordinator: a coordinator that was paused for longer than its lease still believes it is the owner.

  register(owner, generation)   the new owner registers its generation; accepted only if it is larger than every
                                registered one, so registrations never go back
  assign(...)                   accepted only for the CURRENT registered generation (the largest one); a stale or an
                                unregistered generation is rejected, and the rejection is written to the history
  advance(...)                  moves the progress of the allocator without an assignment (no candidate), fenced too

`FENCING=off` switches the check off, but only for a class that was created as a test class without protection
(`gym_class.guarded = false`); every other class is protected whatever the setting is.
"""

import uuid
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection

from ..platform import config, outbox

LOCK_KEY = 61006  # advisory lock of the resource: operations on it are serialized by one number


@dataclass
class Outcome:
    accepted: bool
    reason: str | None
    lamport: int
    assignment_id: str | None = None
    enrollment_id: str | None = None


async def _lock_and_clock(conn: AsyncConnection, seen: int) -> int:
    """Serialize operations; the clock of the resource jumps over what the caller has seen (receive) and ticks."""
    await conn.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
    row = await (
        await conn.execute(
            "UPDATE seat_clock SET lamport = GREATEST(lamport, %s) + 1 WHERE id = 1 RETURNING lamport", (seen,)
        )
    ).fetchone()
    return row["lamport"]


async def current_generation(conn: AsyncConnection) -> int:
    row = await (await conn.execute("SELECT COALESCE(max(generation), 0) AS g FROM seat_generation")).fetchone()
    return row["g"]


async def _history(conn: AsyncConnection, **fields: Any) -> None:
    columns = ", ".join(fields)
    marks = ", ".join(f"%({name})s" for name in fields)
    await conn.execute(f"INSERT INTO seat_history ({columns}) VALUES ({marks})", fields)  # noqa: S608 - fixed names


async def register(conn: AsyncConnection, owner: str, generation: int, seen: int) -> Outcome:
    async with conn.transaction():
        lamport = await _lock_and_clock(conn, seen)
        newest = await current_generation(conn)
        accepted = generation > newest
        reason = None if accepted else f"generation {generation} is not above the registered {newest}"
        if accepted:
            await conn.execute("INSERT INTO seat_generation (generation, owner) VALUES (%s, %s)", (generation, owner))
        await _history(
            conn, op="register", owner=owner, generation=generation, accepted=accepted, reason=reason, lamport=lamport
        )
    return Outcome(accepted, reason, lamport)


async def _check(conn: AsyncConnection, generation: int, class_id: str | None) -> str | None:
    """None if the operation may go on, otherwise the reason of the rejection."""
    newest = await current_generation(conn)
    if generation == newest and newest > 0:
        return None
    if class_id is not None and not config.FENCING:
        row = await (await conn.execute("SELECT guarded FROM class_guard WHERE class_id = %s", (class_id,))).fetchone()
        if row is not None and not row["guarded"]:
            return None  # the experiment without protection, on a test class only
    registered = await (
        await conn.execute("SELECT 1 FROM seat_generation WHERE generation = %s", (generation,))
    ).fetchone()
    return "unregistered-generation" if registered is None else "stale-generation"


async def _advance(conn: AsyncConnection, partition: int, offset: int) -> None:
    await conn.execute(
        """INSERT INTO seat_progress (partition, next_offset) VALUES (%s, %s)
           ON CONFLICT (partition) DO UPDATE
              SET next_offset = GREATEST(seat_progress.next_offset, EXCLUDED.next_offset)""",
        (partition, offset + 1),
    )


async def pick_candidate(conn: AsyncConnection, class_id: str) -> dict[str, Any] | None:
    return await (
        await conn.execute(
            "SELECT enrollment_id, user_id FROM assignable_queue WHERE class_id = %s ORDER BY queue_pos LIMIT 1",
            (class_id,),
        )
    ).fetchone()


async def assign(
    conn: AsyncConnection,
    owner: str,
    generation: int,
    *,
    release_id: str,
    class_id: str,
    enrollment_id: str | None,
    partition: int,
    offset: int,
    seen: int,
) -> Outcome:
    """Write the assignment of the seat freed by `release_id` to `enrollment_id` (None: nobody waits - only the
    progress moves). The generation, the assignment, the event for the Web part, the progress and the history
    are one transaction."""
    async with conn.transaction():
        lamport = await _lock_and_clock(conn, seen)
        reason = await _check(conn, generation, class_id)
        op = "assign" if enrollment_id else "skip"
        if reason is not None:
            await _history(
                conn,
                op=op,
                owner=owner,
                generation=generation,
                accepted=False,
                reason=reason,
                release_id=release_id,
                class_id=class_id,
                enrollment_id=enrollment_id,
                lamport=lamport,
            )
            return Outcome(False, reason, lamport, enrollment_id=enrollment_id)
        assignment_id = None
        if enrollment_id:
            assignment_id = str(uuid.uuid4())
            await conn.execute(
                """INSERT INTO seat_assignment
                       (assignment_id, release_id, class_id, enrollment_id, generation, owner, lamport)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                (assignment_id, release_id, class_id, enrollment_id, generation, owner, lamport),
            )
            await outbox.add(
                conn,
                "seat.assigned",
                assignment_id,
                1,
                {
                    "schema_version": 1,
                    "assignment_id": assignment_id,
                    "release_id": release_id,
                    "class_id": class_id,
                    "enrollment_id": enrollment_id,
                    "generation": generation,
                    "lamport": lamport,
                },
                topic=outbox.SEAT_EVENTS,
                key=class_id,
            )
        await _advance(conn, partition, offset)
        await _history(
            conn,
            op=op,
            owner=owner,
            generation=generation,
            accepted=True,
            reason=None if enrollment_id else "no-candidate",
            release_id=release_id,
            class_id=class_id,
            enrollment_id=enrollment_id,
            assignment_id=assignment_id,
            lamport=lamport,
        )
    return Outcome(True, None, lamport, assignment_id, enrollment_id)


async def progress(conn: AsyncConnection) -> dict[int, int]:
    rows = await (await conn.execute("SELECT partition, next_offset FROM seat_progress")).fetchall()
    return {row["partition"]: row["next_offset"] for row in rows}
