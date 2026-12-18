"""Tickets for the live channel and the feed of notifications (Web lab 5, О5.1, О5.3, Д5.2, Д5.8).

The channel itself (`/v1/ws`, `/v1/sse`) is served by the gateways. Here are the things that need the identity
of the request: a ticket is given to the one who is logged in, and the feed is read by its owner only.
"""

import secrets
from typing import Annotated

from fastapi import APIRouter, Query, Request, Response

from ..platform import config, db
from ..platform.problems import Problem
from ..realtime import feed
from . import identity, schemas, sessions
from .budget import BudgetRoute
from .enrollments import ChangingUser

router = APIRouter(prefix="/v1", route_class=BudgetRoute)


@router.post("/ws-tickets", status_code=201)
async def create_ticket(request: Request, user_id: ChangingUser, response: Response) -> schemas.WsTicket:
    """A ticket for one connection. The user is the one of the request, and the ticket remembers the session."""
    reference, valid_until = await identity.session_of(request)
    ticket = secrets.token_urlsafe(32)
    async with db.connection() as conn:
        row = await (
            await conn.execute(
                """INSERT INTO ws_ticket (token_hash, user_id, session_ref, valid_until, expires_at)
                   VALUES (%s, %s, %s, %s, now() + make_interval(secs => %s)) RETURNING expires_at""",
                (sessions.token_hash(ticket), user_id, reference, valid_until, config.WS_TICKET_TTL_S),
            )
        ).fetchone()
    response.headers["Cache-Control"] = "no-store"
    return schemas.WsTicket(ticket=ticket, expires_at=row["expires_at"])


@router.get("/me/notifications/head")
async def head(user_id: identity.UserId, response: Response) -> schemas.NotificationHead:
    async with db.connection() as conn:
        position = await feed.head(conn, user_id)
    response.headers["Cache-Control"] = "no-store"
    return schemas.NotificationHead(head=position)


@router.get("/me/notifications")
async def notifications(
    user_id: identity.UserId,
    response: Response,
    after: Annotated[int | None, Query(ge=0, description="the last position the client has applied")] = None,
    limit: Annotated[int, Query(ge=1, le=feed.PAGE_LIMIT)] = 50,
) -> schemas.NotificationPage:
    """Without `after`: the newest page. With it: what came after that position, up to `head`."""
    async with db.connection() as conn:
        top = await feed.head(conn, user_id)
        if after is None:
            items = await feed.latest(conn, user_id, limit)
            more = False
        else:
            if after < await feed.purged(conn, user_id):
                raise Problem(
                    410,
                    "cursor-expired",
                    "The history after this position is no longer kept",
                    "Load the current state without `after` and continue from its head",
                )
            if after > top:
                raise Problem(400, "cursor-from-the-future", "The position is greater than the head of the feed")
            items = await feed.after(conn, user_id, after, limit + 1)
            items = [i for i in items if i["pos"] <= top]
            more = len(items) > limit
            items = items[:limit]
    response.headers["Cache-Control"] = "no-store"
    return schemas.NotificationPage(items=[schemas.Notification(**i) for i in items], head=top, has_more=more)


@router.get("/presence")
async def presence(_: identity.StaffMember, response: Response) -> schemas.PresenceList:
    """Who is connected to a gateway now (staff only, Д5.2). A route counts while its lease is valid."""
    async with db.connection() as conn:
        rows = await (
            await conn.execute(
                """SELECT u.id AS user_id, u.name, sum(r.connections)::int AS connections,
                          array_agg(r.gateway ORDER BY r.gateway) AS gateways
                     FROM gateway_route r JOIN app_user u ON u.id = r.user_id
                    WHERE r.lease_until > now() AND r.connections > 0
                    GROUP BY u.id, u.name ORDER BY u.name"""
            )
        ).fetchall()
    response.headers["Cache-Control"] = "no-store"
    return schemas.PresenceList(items=[schemas.Presence(**r) for r in rows])
