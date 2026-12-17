"""Enrollments: the main operation (take a seat or join the waiting list) and reading own rows."""

import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Query, Response
from psycopg import AsyncConnection

from ..domain import enrollment as rules
from ..domain import time_rules
from ..platform import db
from ..platform.problems import Problem
from . import cursor as cursors
from . import schemas
from .identity import UserId

router = APIRouter(prefix="/v1/enrollments")

_SELECT = """
  SELECT e.id, e.class_id, e.status, e.payment, e.price_kopecks, e.currency,
         e.offer_expires_at, e.version, e.created_at,
         CASE WHEN e.status = 'waiting' THEN (
              SELECT count(*) FROM enrollment ahead
               WHERE ahead.class_id = e.class_id AND ahead.status = 'waiting' AND ahead.queue_pos <= e.queue_pos)
         END AS queue_position,
         c.title, c.starts_at,
         club.id AS club_id, club.name AS club_name, club.tz AS club_tz
    FROM enrollment e
    JOIN gym_class c ON c.id = e.class_id
    JOIN club ON club.id = c.club_id
"""


def _to_enrollment(row: dict[str, Any]) -> schemas.Enrollment:
    return schemas.Enrollment(
        id=row["id"],
        class_id=row["class_id"],
        status=row["status"],
        payment=row["payment"],
        price=schemas.money(row["price_kopecks"], row["currency"]),
        queue_position=row["queue_position"],
        offer_expires_at=row["offer_expires_at"],
        version=row["version"],
        created_at=row["created_at"],
        gym_class=schemas.ClassSummary(
            id=row["class_id"], title=row["title"], starts_at=row["starts_at"], club=schemas.club(row)
        ),
    )


async def _one(conn: AsyncConnection, enrollment_id: str, user_id: str) -> schemas.Enrollment | None:
    # the owner is part of the query: somebody else's row is indistinguishable from a missing one
    row = await (
        await conn.execute(_SELECT + " WHERE e.id = %s AND e.user_id = %s", (enrollment_id, user_id))
    ).fetchone()
    return _to_enrollment(row) if row else None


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


async def enroll(conn: AsyncConnection, user_id: str, body: schemas.EnrollmentCreate) -> str:
    """Check the class, take the seat and insert the enrollment. Runs inside the caller's transaction.

    The row of the class is locked first, so everything read below stays true until the commit.
    """
    gym_class = await (
        await conn.execute(
            """SELECT c.starts_at, c.capacity, c.enrolled, c.cancelled, c.price_kopecks, c.currency, club.tz
                 FROM gym_class c JOIN club ON club.id = c.club_id
                WHERE c.id = %s
                  FOR UPDATE OF c""",
            (body.class_id,),
        )
    ).fetchone()
    if gym_class is None:
        raise Problem(404, "class-not-found", "Class not found")
    if gym_class["cancelled"]:
        raise Problem(409, "class-cancelled", "The class is cancelled")

    # read after the lock is granted: waiting for it may have taken time
    now = (await (await conn.execute("SELECT clock_timestamp() AS now")).fetchone())["now"]
    if time_rules.has_started(now, gym_class["starts_at"]):
        raise Problem(409, "class-started", "The class has already started")

    queue = await (
        await conn.execute(
            """SELECT count(*) FILTER (WHERE status = 'offered') AS offered,
                      count(*) FILTER (WHERE status = 'waiting') AS waiting,
                      count(*) FILTER (WHERE user_id = %(user)s
                                         AND status IN ('waiting', 'offered', 'enrolled')) AS own,
                      coalesce(max(queue_pos), 0) + 1 AS next_pos
                 FROM enrollment
                WHERE class_id = %(class)s""",
            {"user": user_id, "class": body.class_id},
        )
    ).fetchone()
    if queue["own"]:
        raise Problem(409, "already-enrolled", "Already enrolled or waiting for this class")
    if body.payment is rules.Payment.MEMBERSHIP:
        await _check_membership(conn, user_id, gym_class)

    seats = rules.Seats(gym_class["capacity"], gym_class["enrolled"], queue["offered"], queue["waiting"])
    status = rules.decide(seats, body.on_full)
    if status is None:
        raise Problem(409, "class-full", "No free seats", "Repeat with on_full=waitlist to join the waiting list")
    if status is rules.Status.ENROLLED:
        await conn.execute("UPDATE gym_class SET enrolled = enrolled + 1 WHERE id = %s", (body.class_id,))

    enrollment_id = str(uuid.uuid4())
    await conn.execute(
        """INSERT INTO enrollment (id, user_id, class_id, status, payment, price_kopecks, currency, queue_pos)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
        (
            enrollment_id,
            user_id,
            body.class_id,
            status,
            body.payment,
            rules.price_kopecks(body.payment, gym_class["price_kopecks"]),
            gym_class["currency"],
            queue["next_pos"] if status is rules.Status.WAITING else None,
        ),
    )
    return enrollment_id


@router.post("", status_code=201)
async def create_enrollment(body: schemas.EnrollmentCreate, user_id: UserId, response: Response) -> schemas.Enrollment:
    async with db.connection() as conn:
        async with conn.transaction():
            enrollment_id = await enroll(conn, user_id, body)
            created = await _one(conn, enrollment_id, user_id)
    # the transaction is committed here; only now is the 201 built
    assert created is not None
    response.headers["Location"] = f"/v1/enrollments/{created.id}"
    return created


@router.get("")
async def list_enrollments(
    user_id: UserId,
    limit: Annotated[int, Query(ge=1, le=50)] = 20,
    cursor: str | None = None,
) -> schemas.EnrollmentPage:
    where, params = " WHERE e.user_id = %s", [user_id]
    if cursor is not None:
        where += " AND (e.created_at, e.id) < (%s, %s)"
        params += cursors.decode(cursor)
    async with db.connection() as conn:
        rows = await (
            # one row more than asked for tells whether there is a next page
            await conn.execute(
                _SELECT + where + " ORDER BY e.created_at DESC, e.id DESC LIMIT %s", [*params, limit + 1]
            )
        ).fetchall()
    page = rows[:limit]
    next_cursor = cursors.encode(page[-1]["created_at"], page[-1]["id"]) if len(rows) > limit else None
    return schemas.EnrollmentPage(items=[_to_enrollment(row) for row in page], next_cursor=next_cursor)


@router.get("/{enrollment_id}")
async def get_enrollment(enrollment_id: str, user_id: UserId) -> schemas.Enrollment:
    found = None
    if "\x00" not in enrollment_id:
        async with db.connection() as conn:
            found = await _one(conn, enrollment_id, user_id)
    if found is None:
        raise Problem(404, "enrollment-not-found", "Enrollment not found")
    return found
