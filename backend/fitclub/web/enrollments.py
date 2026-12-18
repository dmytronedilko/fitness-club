"""Enrollments: taking a seat or joining the waiting list, cancelling, accepting an offered seat."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, Query, Request, Response
from fastapi.responses import JSONResponse
from psycopg import AsyncConnection

from ..platform import db, idempotency, ratelimit
from ..platform.faults import fault
from ..platform.problems import MEDIA_TYPE, Problem
from . import conditional, schemas, seats
from . import cursor as cursors
from .budget import BudgetRoute
from .identity import UserId

router = APIRouter(prefix="/v1/enrollments", route_class=BudgetRoute)


async def changing_user(user_id: UserId) -> str:
    """The user of a request that changes something: counted against the shared rate limit."""
    await ratelimit.check(user_id)
    return user_id


ChangingUser = Annotated[str, Depends(changing_user)]
IfMatch = Annotated[str | None, Header(alias="If-Match")]

_SELECT = """
  SELECT e.id, e.class_id, e.status, e.payment, e.price_kopecks, e.currency,
         e.offer_expires_at, e.note, e.version, e.created_at, coalesce(e.seats, 1) AS seats, e.partner_user_id,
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
        note=row["note"],
        version=row["version"],
        created_at=row["created_at"],
        seats=row["seats"],
        partner_user_id=row["partner_user_id"],
        gym_class=schemas.ClassSummary(
            id=row["class_id"], title=row["title"], starts_at=row["starts_at"], club=schemas.club(row)
        ),
    )


def _not_found() -> Problem:
    return Problem(404, "enrollment-not-found", "Enrollment not found")


async def _one(conn: AsyncConnection, enrollment_id: str, user_id: str) -> schemas.Enrollment:
    # the owner is part of the query: somebody else's row is indistinguishable from a missing one
    if "\x00" in enrollment_id:  # PostgreSQL text cannot hold NUL; such a row does not exist
        raise _not_found()
    row = await (
        await conn.execute(_SELECT + " WHERE e.id = %s AND e.user_id = %s", (enrollment_id, user_id))
    ).fetchone()
    if row is None:
        raise _not_found()
    return _to_enrollment(row)


@router.post("", status_code=201, response_model=schemas.Enrollment)
async def create_enrollment(
    request: Request,
    body: schemas.EnrollmentCreate,
    user_id: ChangingUser,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> Response:
    key = idempotency.check_key(idempotency_key)
    async with db.connection() as conn:

        async def work() -> idempotency.Answer:
            enrollment_id = await seats.take(conn, user_id, body)
            created = await _one(conn, enrollment_id, user_id)
            return idempotency.Answer(
                201,
                created.model_dump(mode="json"),
                {"Location": f"/v1/enrollments/{created.id}", "ETag": conditional.etag(created.version)},
            )

        outcome = await idempotency.execute(
            conn,
            user_id=user_id,
            operation="POST /v1/enrollments",
            key=key,
            body_fingerprint=idempotency.fingerprint(body),
            instance=request.url.path,
            work=work,
        )
    # the transaction is committed here; only now is the answer built
    answer = outcome.answer
    if answer.status == 201 and not outcome.replayed:
        fault("after_commit_before_response")
    headers = answer.headers | ({"Idempotency-Replayed": "true"} if outcome.replayed else {})
    media_type = "application/json" if answer.status < 400 else MEDIA_TYPE
    return JSONResponse(answer.body, status_code=answer.status, headers=headers, media_type=media_type)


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
async def get_enrollment(enrollment_id: str, user_id: UserId, response: Response) -> schemas.Enrollment:
    async with db.connection() as conn:
        found = await _one(conn, enrollment_id, user_id)
    response.headers["ETag"] = conditional.etag(found.version)
    return found


@router.patch("/{enrollment_id}")
async def update_enrollment(
    enrollment_id: str,
    body: schemas.EnrollmentUpdate,
    user_id: ChangingUser,
    response: Response,
    if_match: IfMatch = None,
) -> schemas.Enrollment:
    async with db.connection() as conn:
        async with conn.transaction():
            await _one(conn, enrollment_id, user_id)
            versions = conditional.required_versions(if_match)
            written = await (
                await conn.execute(
                    # the version is compared by the statement that writes: nothing fits in between
                    """UPDATE enrollment SET note = %(note)s, version = version + 1
                        WHERE id = %(id)s AND user_id = %(user)s
                          AND (%(versions)s::int[] IS NULL OR version = ANY (%(versions)s))
                       RETURNING id""",
                    {"note": body.note, "id": enrollment_id, "user": user_id, "versions": versions},
                )
            ).fetchone()
            if written is None:
                raise seats.stale()
            updated = await _one(conn, enrollment_id, user_id)
    response.headers["ETag"] = conditional.etag(updated.version)
    return updated


@router.post("/{enrollment_id}/cancel")
async def cancel_enrollment(enrollment_id: str, user_id: ChangingUser, response: Response) -> schemas.Enrollment:
    async with db.connection() as conn:
        async with conn.transaction():
            found = await _one(conn, enrollment_id, user_id)
            await seats.cancel(conn, enrollment_id, found.class_id, user_id)
            cancelled = await _one(conn, enrollment_id, user_id)
    response.headers["ETag"] = conditional.etag(cancelled.version)
    return cancelled


@router.post("/{enrollment_id}/accept")
async def accept_offer(
    enrollment_id: str, user_id: ChangingUser, response: Response, if_match: IfMatch = None
) -> schemas.Enrollment:
    async with db.connection() as conn:
        async with conn.transaction():
            found = await _one(conn, enrollment_id, user_id)
            versions = conditional.required_versions(if_match)
            await seats.accept(conn, enrollment_id, found.class_id, user_id, versions)
            accepted = await _one(conn, enrollment_id, user_id)
    response.headers["ETag"] = conditional.etag(accepted.version)
    return accepted
