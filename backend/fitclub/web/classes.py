"""The schedule of group classes, public, and the staff action: a trainer cancels their class."""

from typing import Any

from fastapi import APIRouter

from ..domain.enrollment import Seats
from ..platform import db
from ..platform.problems import Problem
from . import schemas, seats
from .budget import BudgetRoute
from .identity import StaffMember

router = APIRouter(prefix="/v1/classes", route_class=BudgetRoute)

_SELECT = """
  SELECT c.id, c.title, c.starts_at, c.duration_min, c.capacity, c.enrolled, c.cancelled,
         c.price_kopecks, c.currency,
         club.id AS club_id, club.name AS club_name, club.tz AS club_tz,
         u.id AS trainer_id, u.name AS trainer_name,
         c.offered, q.waiting
    FROM gym_class c
    JOIN club ON club.id = c.club_id
    JOIN app_user u ON u.id = c.trainer_id
   CROSS JOIN LATERAL (
         SELECT count(*) FILTER (WHERE e.status = 'waiting') AS waiting
           FROM enrollment e
          WHERE e.class_id = c.id) q
"""


def _to_class(row: dict[str, Any]) -> schemas.GymClass:
    seats = Seats(capacity=row["capacity"], enrolled=row["enrolled"], offered=row["offered"], waiting=row["waiting"])
    return schemas.GymClass(
        id=row["id"],
        title=row["title"],
        club=schemas.club(row),
        trainer=schemas.Trainer(id=row["trainer_id"], name=row["trainer_name"]),
        starts_at=row["starts_at"],
        duration_min=row["duration_min"],
        capacity=row["capacity"],
        enrolled=row["enrolled"],
        free_seats=seats.free,
        waiting=row["waiting"],
        price=schemas.money(row["price_kopecks"], row["currency"]),
        cancelled=row["cancelled"],
    )


@router.get("")
async def list_classes() -> schemas.ClassList:
    async with db.connection() as conn:
        rows = await (
            await conn.execute(_SELECT + " WHERE c.starts_at > now() ORDER BY c.starts_at, c.id LIMIT 200")
        ).fetchall()
    return schemas.ClassList(items=[_to_class(row) for row in rows])


@router.get("/{class_id}")
async def get_class(class_id: str) -> schemas.GymClass:
    row = None
    if "\x00" not in class_id:  # PostgreSQL text cannot hold NUL; such a class does not exist
        async with db.connection() as conn:
            row = await (await conn.execute(_SELECT + " WHERE c.id = %s", (class_id,))).fetchone()
    if row is None:
        raise Problem(404, "class-not-found", "Class not found")
    return _to_class(row)


@router.post("/{class_id}/close")
async def close_class(class_id: str, staff: StaffMember) -> schemas.GymClass:
    if "\x00" in class_id:
        raise Problem(404, "class-not-found", "Class not found")
    async with db.connection() as conn:
        async with conn.transaction():
            await seats.close_class(conn, class_id, staff.id)
            row = await (await conn.execute(_SELECT + " WHERE c.id = %s", (class_id,))).fetchone()
    return _to_class(row)
