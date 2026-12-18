"""Taking, releasing and offering the seats of a class.

Every function here runs inside a transaction of the caller. `gym_class.enrolled` and
`gym_class.offered` change only here, in the same transaction as the enrollment rows they count.
Whoever changes several rows of one class locks the row of the class first, so the order of locks
is the same everywhere.
"""

import asyncio
import uuid
from typing import Any

from psycopg import AsyncConnection
from psycopg.errors import UniqueViolation

from ..domain import enrollment as rules
from ..domain import time_rules
from ..platform import config, flags, outbox
from ..platform.problems import Problem
from . import schemas

_CLASS = """SELECT c.starts_at, c.capacity, c.enrolled, c.offered, c.cancelled, c.guarded,
                   c.price_kopecks, c.currency, club.tz
              FROM gym_class c JOIN club ON club.id = c.club_id
             WHERE c.id = %s"""


async def lock_class(conn: AsyncConnection, class_id: str) -> dict[str, Any] | None:
    return await (await conn.execute(_CLASS + " FOR UPDATE OF c", (class_id,))).fetchone()


async def database_now(conn: AsyncConnection):
    # read after a lock is granted: waiting for it may have taken time
    return (await (await conn.execute("SELECT clock_timestamp() AS now")).fetchone())["now"]


def _not_found() -> Problem:
    return Problem(404, "class-not-found", "Class not found")


def _full() -> Problem:
    return Problem(409, "class-full", "No free seats", "Repeat with on_full=waitlist to join the waiting list")


def _already() -> Problem:
    return Problem(409, "already-enrolled", "Already enrolled or waiting for this class")


async def _check_open(conn: AsyncConnection, gym_class: dict[str, Any]) -> None:
    if gym_class["cancelled"]:
        raise Problem(409, "class-cancelled", "The class is cancelled")
    if time_rules.has_started(await database_now(conn), gym_class["starts_at"]):
        raise Problem(409, "class-started", "The class has already started")


async def _check_membership(conn: AsyncConnection, user_id: str, gym_class: dict[str, Any]) -> None:
    row = await (
        await conn.execute("SELECT class_credits, valid_until FROM membership WHERE member_id = %s", (user_id,))
    ).fetchone()
    if row is None:
        reason = "The user has no membership"
    elif not time_rules.membership_valid(gym_class["starts_at"], row["valid_until"], gym_class["tz"]):
        reason = f"The membership is valid until {row['valid_until']} inclusive, the class is later"
    elif row["class_credits"] == 0:
        reason = "The membership has no class credits left"
    else:
        return
    raise Problem(409, "membership-not-usable", "Membership cannot be used", reason + "; payment=single is possible")


async def _has_place(conn: AsyncConnection, user_id: str, class_id: str) -> bool:
    row = await (
        await conn.execute(
            """SELECT 1 FROM enrollment
                WHERE user_id = %s AND class_id = %s AND status IN ('waiting', 'offered', 'enrolled')""",
            (user_id, class_id),
        )
    ).fetchone()
    return row is not None


async def _needed(conn: AsyncConnection, user_id: str, body: schemas.EnrollmentCreate) -> int:
    """Seats the request asks for. A request without a partner takes one seat (a client of the previous version).

    A partner is accepted only while the flag `paired-enrollment` is on, and must be another existing user.
    """
    if body.partner_user_id is None:
        return 1
    if not await flags.enabled("paired-enrollment", user_id):
        raise Problem(
            409, "paired-enrollment-disabled", "Paired enrollment is not available", "The feature is switched off"
        )
    if body.partner_user_id == user_id:
        raise Problem(422, "invalid-partner", "The partner must be another person")
    found = await (await conn.execute("SELECT 1 FROM app_user WHERE id = %s", (body.partner_user_id,))).fetchone()
    if found is None:
        raise Problem(422, "invalid-partner", "The partner does not exist")
    return 2


async def _insert(
    conn: AsyncConnection,
    user_id: str,
    body: schemas.EnrollmentCreate,
    gym_class: dict[str, Any],
    status: rules.Status,
    queue_pos: int | None,
    needed: int = 1,
) -> str:
    enrollment_id = str(uuid.uuid4())
    try:
        await conn.execute(
            """INSERT INTO enrollment (id, user_id, class_id, status, payment, price_kopecks, currency, queue_pos,
                                      seats, partner_user_id)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (
                enrollment_id,
                user_id,
                body.class_id,
                status,
                body.payment,
                rules.price_kopecks(body.payment, gym_class["price_kopecks"]),
                gym_class["currency"],
                queue_pos,
                needed,
                body.partner_user_id,
            ),
        )
    except UniqueViolation as error:
        if error.diag.constraint_name == "enrollment_one_active":
            raise _already() from None
        raise
    await outbox.add(
        conn,
        "enrollment.created",
        enrollment_id,
        1,
        {
            "enrollment_id": enrollment_id,
            "class_id": body.class_id,
            "user_id": user_id,
            "status": str(status.value),
            **({"seats": needed} if needed > 1 else {}),
        },
    )
    return enrollment_id


async def take(conn: AsyncConnection, user_id: str, body: schemas.EnrollmentCreate) -> str:
    """The main operation: take a seat or join the waiting list. Returns the id of the enrollment.

    INVARIANT_MODE chooses how "no more people than seats" is kept: `protected` locks the row of the
    class, `conditional` takes the seat with one conditional UPDATE. `unprotected` exists for the
    comparison and applies only to classes created with guarded = false.
    """
    needed = await _needed(conn, user_id, body)
    if config.INVARIANT_MODE == "conditional":
        return await _take_conditionally(conn, user_id, body, needed)
    if config.INVARIANT_MODE == "unprotected":
        row = await (await conn.execute("SELECT guarded FROM gym_class WHERE id = %s", (body.class_id,))).fetchone()
        if row is not None and not row["guarded"]:
            return await _take_unprotected(conn, user_id, body, needed)
    return await _take_locked(conn, user_id, body, needed)


async def _take_locked(conn: AsyncConnection, user_id: str, body: schemas.EnrollmentCreate, needed: int = 1) -> str:
    gym_class = await lock_class(conn, body.class_id)
    if gym_class is None:
        raise _not_found()
    await _check_open(conn, gym_class)

    queue = await (
        await conn.execute(
            """SELECT count(*) FILTER (WHERE status = 'waiting') AS waiting,
                      coalesce(max(queue_pos), 0) + 1 AS next_pos
                 FROM enrollment
                WHERE class_id = %s""",
            (body.class_id,),
        )
    ).fetchone()
    if await _has_place(conn, user_id, body.class_id):
        raise _already()
    if body.payment is rules.Payment.MEMBERSHIP:
        await _check_membership(conn, user_id, gym_class)

    seats = rules.Seats(
        gym_class["capacity"], gym_class["enrolled"], gym_class["offered"], queue["waiting"], needed=needed
    )
    status = rules.decide(seats, body.on_full)
    if status is None:
        raise _full()
    if status is rules.Status.ENROLLED:
        await conn.execute("UPDATE gym_class SET enrolled = enrolled + %s WHERE id = %s", (needed, body.class_id))
    position = queue["next_pos"] if status is rules.Status.WAITING else None
    return await _insert(conn, user_id, body, gym_class, status, position, needed)


async def _take_conditionally(
    conn: AsyncConnection, user_id: str, body: schemas.EnrollmentCreate, needed: int = 1
) -> str:
    # The check and the increment are one statement. If another transaction changed the row
    # meanwhile, PostgreSQL re-evaluates the condition on the new version of the row.
    gym_class = await (
        await conn.execute(
            """UPDATE gym_class c SET enrolled = c.enrolled + %(n)s
                 FROM club
                WHERE club.id = c.club_id AND c.id = %(class)s
                  AND NOT c.cancelled AND c.starts_at > clock_timestamp()
                  AND c.enrolled + c.offered + %(n)s <= c.capacity
                  AND NOT EXISTS (SELECT 1 FROM enrollment w WHERE w.class_id = c.id AND w.status = 'waiting')
               RETURNING c.starts_at, c.price_kopecks, c.currency, club.tz""",
            {"n": needed, "class": body.class_id},
        )
    ).fetchone()
    if gym_class is not None:
        if body.payment is rules.Payment.MEMBERSHIP:
            await _check_membership(conn, user_id, gym_class)  # a refusal rolls the increment back
        return await _insert(conn, user_id, body, gym_class, rules.Status.ENROLLED, None, needed)

    # No seat was taken. Find out why; only joining the queue needs the lock, a refusal does not.
    if body.on_full is rules.OnFull.WAITLIST:
        return await _take_locked(conn, user_id, body, needed)
    gym_class = await (await conn.execute(_CLASS, (body.class_id,))).fetchone()
    if gym_class is None:
        raise _not_found()
    await _check_open(conn, gym_class)
    if await _has_place(conn, user_id, body.class_id):
        raise _already()
    raise _full()


async def _take_unprotected(
    conn: AsyncConnection, user_id: str, body: schemas.EnrollmentCreate, needed: int = 1
) -> str:
    # deliberately wrong: the check and the write are separate, with a pause between them
    gym_class = await (await conn.execute(_CLASS, (body.class_id,))).fetchone()
    await _check_open(conn, gym_class)
    if gym_class["enrolled"] + gym_class["offered"] + needed > gym_class["capacity"]:
        raise _full()
    await asyncio.sleep(config.RACE_WINDOW_MS / 1000)
    await conn.execute("UPDATE gym_class SET enrolled = enrolled + %s WHERE id = %s", (needed, body.class_id))
    return await _insert(conn, user_id, body, gym_class, rules.Status.ENROLLED, None, needed)


async def offer_free_seats(conn: AsyncConnection, class_id: str) -> list[str]:
    """Offer the free seats to the head of the queue, strictly in order: a paired enrollment at the head waits until
    two seats are free, nobody overtakes it.

    The caller holds the lock of the class row. Returns the ids of the enrollments that got an offer.
    """
    offered: list[str] = []
    if config.SEAT_ALLOCATOR == "dpc":
        return offered  # the allocator of the DPC part decides; its answer comes as `seat.assigned` (apply_assignment)
    while True:
        row = await (
            await conn.execute(
                """WITH head AS (
                       SELECT id, coalesce(seats, 1) AS n FROM enrollment
                        WHERE class_id = %(class)s AND status = 'waiting' ORDER BY queue_pos LIMIT 1),
                   seat AS (
                       UPDATE gym_class c SET offered = c.offered + head.n
                         FROM head
                        WHERE c.id = %(class)s
                          AND NOT c.cancelled AND c.starts_at > clock_timestamp()
                          AND c.enrolled + c.offered + head.n <= c.capacity
                       RETURNING c.id)
                   UPDATE enrollment e
                      SET status = 'offered', offer_expires_at = clock_timestamp() + %(ttl)s, version = e.version + 1
                     FROM seat
                    WHERE e.id = (SELECT id FROM head)
                   RETURNING e.id, e.user_id, e.version, e.offer_expires_at""",
                {"class": class_id, "ttl": time_rules.OFFER_TTL},
            )
        ).fetchone()
        if row is None:
            return offered
        offered.append(row["id"])
        await outbox.add(
            conn,
            "seat.offered",
            row["id"],
            row["version"],
            {
                "enrollment_id": row["id"],
                "class_id": class_id,
                "user_id": row["user_id"],
                "offer_expires_at": row["offer_expires_at"].isoformat(),
            },
        )


async def cancel(conn: AsyncConnection, enrollment_id: str, class_id: str, user_id: str) -> None:
    """Cancel an enrollment and pass the seat it held on. Cancelling again changes nothing (Д2.5)."""
    await lock_class(conn, class_id)
    row = await (
        await conn.execute(
            "SELECT status, coalesce(seats, 1) AS seats FROM enrollment WHERE id = %s AND user_id = %s",
            (enrollment_id, user_id),
        )
    ).fetchone()
    if row is None:
        raise Problem(404, "enrollment-not-found", "Enrollment not found")
    status = rules.Status(row["status"])
    if status is rules.Status.CANCELLED:
        return
    if not rules.can_transition(status, rules.Status.CANCELLED):
        raise Problem(409, "enrollment-not-active", "The enrollment is no longer active", f"Its status is {status}")

    cancelled = await (
        await conn.execute(
            """UPDATE enrollment SET status = 'cancelled', offer_expires_at = NULL, version = version + 1
                WHERE id = %s AND user_id = %s RETURNING version""",
            (enrollment_id, user_id),
        )
    ).fetchone()
    if status is not rules.Status.WAITING:  # a waiting person held no seat
        await outbox.add(
            conn,
            "seat.released",
            enrollment_id,
            cancelled["version"],
            {
                "schema_version": 1,
                "enrollment_id": enrollment_id,
                "class_id": class_id,
                "user_id": user_id,
                "reason": "cancelled",
            },
            key=class_id,
        )
    if status is rules.Status.ENROLLED:
        await conn.execute("UPDATE gym_class SET enrolled = enrolled - %s WHERE id = %s", (row["seats"], class_id))
    elif status is rules.Status.OFFERED:
        await conn.execute("UPDATE gym_class SET offered = offered - %s WHERE id = %s", (row["seats"], class_id))
    if status is not rules.Status.WAITING:
        await offer_free_seats(conn, class_id)


async def accept(
    conn: AsyncConnection, enrollment_id: str, class_id: str, user_id: str, versions: list[int] | None
) -> None:
    """Accept an offered seat. `versions` come from If-Match; None stands for `*`."""
    gym_class = await lock_class(conn, class_id)
    # the version, the state and the deadline are checked by the statement that writes (Д2.4)
    written = await (
        await conn.execute(
            """UPDATE enrollment e
                  SET status = 'enrolled', offer_expires_at = NULL, version = e.version + 1
                 FROM gym_class c
                WHERE c.id = e.class_id AND e.id = %(id)s AND e.user_id = %(user)s
                  AND (%(versions)s::int[] IS NULL OR e.version = ANY (%(versions)s))
                  AND e.status = 'offered' AND e.offer_expires_at > clock_timestamp()
                  AND NOT c.cancelled AND c.starts_at > clock_timestamp()
               RETURNING e.id, coalesce(e.seats, 1) AS seats""",
            {"id": enrollment_id, "user": user_id, "versions": versions},
        )
    ).fetchone()
    if written is not None:
        await conn.execute(
            "UPDATE gym_class SET offered = offered - %(n)s, enrolled = enrolled + %(n)s WHERE id = %(id)s",
            {"n": written["seats"], "id": class_id},
        )
        return

    row = await (
        await conn.execute(
            "SELECT status, version FROM enrollment WHERE id = %s AND user_id = %s", (enrollment_id, user_id)
        )
    ).fetchone()
    if row is None:
        raise Problem(404, "enrollment-not-found", "Enrollment not found")
    if versions is not None and row["version"] not in versions:
        raise stale()
    if row["status"] != rules.Status.OFFERED:
        raise Problem(409, "no-open-offer", "There is no offer to accept", f"The status is {row['status']}")
    await _check_open(conn, gym_class)
    raise Problem(409, "offer-expired", "The offer has expired", "An offered seat is held for 15 minutes")


async def close_class(conn: AsyncConnection, class_id: str, trainer_id: str) -> None:
    """The trainer cancels their class: every active enrollment is cancelled with it.

    Closing a cancelled class again changes nothing. A class of another trainer is a 404, like a missing one.
    """
    gym_class = await (
        await conn.execute(
            "SELECT cancelled, starts_at FROM gym_class WHERE id = %s AND trainer_id = %s FOR UPDATE",
            (class_id, trainer_id),
        )
    ).fetchone()
    if gym_class is None:
        raise _not_found()
    if gym_class["cancelled"]:
        return
    if time_rules.has_started(await database_now(conn), gym_class["starts_at"]):
        raise Problem(409, "class-started", "The class has already started")
    affected = await (
        await conn.execute(
            """UPDATE enrollment SET status = 'cancelled', offer_expires_at = NULL, version = version + 1
                WHERE class_id = %s AND status IN ('waiting', 'offered', 'enrolled')
               RETURNING id, user_id""",
            (class_id,),
        )
    ).fetchall()
    await conn.execute(
        "UPDATE gym_class SET cancelled = true, enrolled = 0, offered = 0 WHERE id = %s AND trainer_id = %s",
        (class_id, trainer_id),
    )
    # a class is cancelled once, so the version of this fact is 1
    await outbox.add(
        conn,
        "class.cancelled",
        class_id,
        1,
        {"class_id": class_id, "trainer_id": trainer_id, "affected": [dict(row) for row in affected]},
    )


def stale() -> Problem:
    return Problem(412, "version-mismatch", "The enrollment has changed", "Read it again and repeat with its new ETag")


async def expire_offers(conn: AsyncConnection) -> int:
    """Close offers whose time has run out and pass their seats on. Returns how many were closed."""
    classes = await (
        await conn.execute(
            """SELECT DISTINCT class_id FROM enrollment
                WHERE status = 'offered' AND offer_expires_at <= clock_timestamp() LIMIT 100"""
        )
    ).fetchall()
    total = 0
    for found in classes:
        async with conn.transaction():
            locked = await (
                await conn.execute("SELECT 1 FROM gym_class WHERE id = %s FOR UPDATE SKIP LOCKED", (found["class_id"],))
            ).fetchone()
            if locked is None:
                continue  # somebody works with this class now; the next sweep will return to it
            closed = await (
                await conn.execute(
                    """UPDATE enrollment SET status = 'expired', offer_expires_at = NULL, version = version + 1
                        WHERE class_id = %s AND status = 'offered' AND offer_expires_at <= clock_timestamp()
                       RETURNING id, user_id, version, coalesce(seats, 1) AS seats""",
                    (found["class_id"],),
                )
            ).fetchall()
            if closed:
                await conn.execute(
                    "UPDATE gym_class SET offered = offered - %s WHERE id = %s",
                    (sum(gone["seats"] for gone in closed), found["class_id"]),
                )
                for gone in closed:
                    await outbox.add(
                        conn,
                        "seat.released",
                        gone["id"],
                        gone["version"],
                        {
                            "schema_version": 1,
                            "enrollment_id": gone["id"],
                            "class_id": found["class_id"],
                            "user_id": gone["user_id"],
                            "reason": "expired",
                        },
                        key=found["class_id"],
                    )
                await offer_free_seats(conn, found["class_id"])
            total += len(closed)
    return total


async def apply_assignment(conn: AsyncConnection, data: dict[str, Any], lamport: int | None = None) -> str:
    """Apply the assignment of the DPC allocator to the enrollment, ONCE per `assignment_id`.

    Returns "duplicate" for an assignment that was applied before, "offered" if the person got the offer, or the
    reason it was skipped: the person no longer waits, the class is closed, or the seat is not free any more
    (the capacity is checked here again, under the lock of the class, whatever the allocator decided).
    """
    marked = await (
        await conn.execute(
            """INSERT INTO applied_assignment (assignment_id, enrollment_id, outcome, lamport)
               VALUES (%s, %s, 'pending', %s) ON CONFLICT DO NOTHING RETURNING 1""",
            (data["assignment_id"], data["enrollment_id"], lamport),
        )
    ).fetchone()
    if marked is None:
        return "duplicate"
    gym_class = await lock_class(conn, data["class_id"])
    row = await (
        await conn.execute(
            "SELECT status, coalesce(seats, 1) AS seats FROM enrollment WHERE id = %s", (data["enrollment_id"],)
        )
    ).fetchone()
    outcome = "offered"
    if gym_class is None or row is None or row["status"] != rules.Status.WAITING:
        outcome = "not-waiting"
    elif gym_class["cancelled"] or time_rules.has_started(await database_now(conn), gym_class["starts_at"]):
        outcome = "class-closed"
    elif gym_class["enrolled"] + gym_class["offered"] + row["seats"] > gym_class["capacity"]:
        outcome = "no-free-seat"
    else:
        await conn.execute(
            "UPDATE gym_class SET offered = offered + %s WHERE id = %s", (row["seats"], data["class_id"])
        )
        offer = await (
            await conn.execute(
                """UPDATE enrollment
                      SET status = 'offered', offer_expires_at = clock_timestamp() + %s, version = version + 1
                    WHERE id = %s RETURNING version, user_id, offer_expires_at""",
                (time_rules.OFFER_TTL, data["enrollment_id"]),
            )
        ).fetchone()
        await outbox.add(
            conn,
            "seat.offered",
            data["enrollment_id"],
            offer["version"],
            {
                "enrollment_id": data["enrollment_id"],
                "class_id": data["class_id"],
                "user_id": offer["user_id"],
                "offer_expires_at": offer["offer_expires_at"].isoformat(),
            },
        )
    await conn.execute(
        "UPDATE applied_assignment SET outcome = %s WHERE assignment_id = %s", (outcome, data["assignment_id"])
    )
    return outcome
