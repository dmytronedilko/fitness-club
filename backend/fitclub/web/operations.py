"""Charging a class credit from the membership: a long operation done by the external system (Web lab 4).

`POST /v1/enrollments/{id}/visits` only records the intention: the operation and the event
`visit.requested` are written in ONE transaction, the answer is 202. The worker calls the external
system later. The state of the operation is read at `GET /v1/operations/{id}`, by its owner only.
"""

import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Header, Request, Response
from fastapi.responses import JSONResponse
from psycopg import AsyncConnection
from psycopg.errors import UniqueViolation
from pydantic import BaseModel, ConfigDict

from ..platform import config, db, idempotency, outbox
from ..platform.problems import MEDIA_TYPE, Problem
from . import conditional, schemas
from .budget import BudgetRoute
from .enrollments import ChangingUser
from .identity import UserId

KIND = "visit-charge"
router = APIRouter(prefix="/v1", route_class=BudgetRoute)

_SELECT = """SELECT id, kind, enrollment_id, state, version, result, reason, created_at, updated_at
               FROM operations"""


class _Charge(BaseModel):
    """What the request means, for the fingerprint of the Idempotency-Key."""

    model_config = ConfigDict(extra="forbid")
    enrollment_id: str


def _to_operation(row: dict[str, Any]) -> schemas.Operation:
    return schemas.Operation(**row)


async def _start(conn: AsyncConnection, user_id: str, enrollment_id: str) -> schemas.Operation:
    enrollment = await (
        await conn.execute(
            """SELECT e.status, e.payment, e.class_id, m.class_credits
                 FROM enrollment e LEFT JOIN membership m ON m.member_id = e.user_id
                WHERE e.id = %s AND e.user_id = %s FOR UPDATE OF e""",
            (enrollment_id, user_id),
        )
    ).fetchone()
    if enrollment is None:
        raise Problem(404, "enrollment-not-found", "Enrollment not found")
    if enrollment["status"] != "enrolled":
        raise Problem(
            409,
            "enrollment-not-active",
            "Only a confirmed enrollment can be charged",
            f"Its status is {enrollment['status']}",
        )
    if enrollment["payment"] != "membership":
        raise Problem(409, "not-a-membership-enrollment", "This enrollment is paid for the single visit")
    if not enrollment["class_credits"]:
        raise Problem(409, "membership-not-usable", "The membership has no class credits left")
    operation_id = str(uuid.uuid4())
    try:
        await conn.execute(
            "INSERT INTO operations (id, user_id, kind, enrollment_id) VALUES (%s, %s, %s, %s)",
            (operation_id, user_id, KIND, enrollment_id),
        )
    except UniqueViolation:
        raise Problem(409, "visit-already-charged", "A charge for this enrollment is already running or done") from None
    await outbox.add(
        conn,
        "visit.requested",
        operation_id,
        1,
        {
            "operation_id": operation_id,
            "enrollment_id": enrollment_id,
            "class_id": enrollment["class_id"],
            "user_id": user_id,
        },
    )
    row = await (await conn.execute(_SELECT + " WHERE id = %s", (operation_id,))).fetchone()
    return _to_operation(row)


@router.post("/enrollments/{enrollment_id}/visits", status_code=202, response_model=schemas.Operation)
async def charge_visit(
    request: Request,
    enrollment_id: str,
    user_id: ChangingUser,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> Response:
    key = idempotency.check_key(idempotency_key)
    async with db.connection() as conn:

        async def work() -> idempotency.Answer:
            started = await _start(conn, user_id, enrollment_id)
            return idempotency.Answer(
                202,
                started.model_dump(mode="json"),
                {"Location": f"/v1/operations/{started.id}", "Retry-After": str(config.OPERATION_RETRY_AFTER_S)},
            )

        outcome = await idempotency.execute(
            conn,
            user_id=user_id,
            operation=f"POST /v1/enrollments/{enrollment_id}/visits",
            key=key,
            body_fingerprint=idempotency.fingerprint(_Charge(enrollment_id=enrollment_id)),
            instance=request.url.path,
            work=work,
        )
    answer = outcome.answer
    headers = answer.headers | ({"Idempotency-Replayed": "true"} if outcome.replayed else {})
    return JSONResponse(
        answer.body,
        status_code=answer.status,
        headers=headers,
        media_type="application/json" if answer.status < 400 else MEDIA_TYPE,
    )


@router.get("/operations/{operation_id}")
async def get_operation(operation_id: str, user_id: UserId, response: Response) -> schemas.Operation:
    if "\x00" in operation_id:
        raise Problem(404, "operation-not-found", "Operation not found")
    async with db.connection() as conn:
        # the owner is part of the query: somebody else's operation is indistinguishable from a missing one
        row = await (
            await conn.execute(_SELECT + " WHERE id = %s AND user_id = %s", (operation_id, user_id))
        ).fetchone()
    if row is None:
        raise Problem(404, "operation-not-found", "Operation not found")
    found = _to_operation(row)
    response.headers["ETag"] = conditional.etag(found.version)
    if found.state in {"pending", "running"}:
        response.headers["Retry-After"] = str(config.OPERATION_RETRY_AFTER_S)
    return found
