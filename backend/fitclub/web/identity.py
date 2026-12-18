"""Who sends the request (Web lab 3, О3.1).

A browser sends the session cookie, a client without cookies sends `Authorization: Bearer <JWT>`.
The owner of an object is always taken from here, never from a body or a header chosen by the client.
A request with an Authorization header is judged by that header alone: a bad token does not fall
back to the cookie.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Annotated

from fastapi import Depends, Request

from ..platform import db
from ..platform.problems import Problem
from . import sessions, tokens


@dataclass(frozen=True)
class User:
    id: str
    login: str
    name: str
    role: str


def unauthenticated() -> Problem:
    return Problem(
        401, "unauthenticated", "Authentication required", "Log in first", headers={"WWW-Authenticate": "Bearer"}
    )


def bearer_token(request: Request) -> str | None:
    header = request.headers.get("authorization")
    if header is None:
        return None
    scheme, _, token = header.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise unauthenticated()
    return token


async def current_user(request: Request) -> User:
    token = bearer_token(request)
    row = None
    if token is not None:
        claims = tokens.read(token)
        if claims is None:
            raise unauthenticated()
        async with db.connection() as conn:
            row = await tokens.user_of(conn, claims)
    elif cookie := request.cookies.get(sessions.COOKIE):
        async with db.connection() as conn:
            row = await sessions.user_of(conn, cookie)
    if row is None:
        raise unauthenticated()
    return User(**row)


async def session_of(request: Request) -> tuple[str, datetime]:
    """(reference, end) of the session or JWT that authenticated this request, which is already authenticated."""
    token = bearer_token(request)
    if token is not None:
        claims = tokens.read(token)
        if claims is None:
            raise unauthenticated()
        return tokens.reference(claims), claims.expires_at
    cookie = request.cookies.get(sessions.COOKIE) or ""
    async with db.connection() as conn:
        row = await (
            await conn.execute("SELECT expires_at FROM session WHERE token_hash = %s", (sessions.token_hash(cookie),))
        ).fetchone()
    if row is None:
        raise unauthenticated()
    return sessions.reference(cookie), row["expires_at"]


CurrentUser = Annotated[User, Depends(current_user)]


async def current_user_id(user: CurrentUser) -> str:
    return user.id


UserId = Annotated[str, Depends(current_user_id)]


async def staff_member(user: CurrentUser) -> User:
    if user.role != "staff":
        raise Problem(403, "staff-only", "This action is for staff", "Your role does not allow it")
    return user


StaffMember = Annotated[User, Depends(staff_member)]
