"""Passwords and server-side sessions (Web lab 3, О3.1).

The browser gets a random token in an HttpOnly cookie. PostgreSQL keeps the SHA-256 of the token,
so both instances recognise the session, logging out deletes it for both, and a leaked copy of the
table contains nothing that could be sent as a cookie.
"""

import asyncio
import hashlib
import secrets
from datetime import datetime

import argon2
from fastapi import Response
from psycopg import AsyncConnection

from ..platform import config, db

COOKIE = "session"

_hasher = argon2.PasswordHasher()
# Verified when the login does not exist, so that both refusals cost the same time.
_DUMMY_HASH = _hasher.hash(secrets.token_urlsafe(16))
# One verification takes 64 MiB and tens of milliseconds of CPU: a few at a time per instance.
_verifying = asyncio.Semaphore(4)


def _matches(stored: str, password: str) -> bool:
    try:
        return _hasher.verify(stored, password)
    except argon2.exceptions.Argon2Error, argon2.exceptions.InvalidHashError:
        return False


async def authenticate(login: str, password: str) -> str | None:
    """The id of the user with this login and password, or None."""
    row = None
    if "\x00" not in login:
        async with db.connection() as conn:
            row = await (
                await conn.execute("SELECT id, password_hash FROM app_user WHERE login = %s", (login,))
            ).fetchone()
    # the connection is back in the pool before the slow part
    known = row is not None and row["password_hash"].startswith("$argon2")
    async with _verifying:
        ok = await asyncio.to_thread(_matches, row["password_hash"] if known else _DUMMY_HASH, password)
    return row["id"] if known and ok else None


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def reference(token: str) -> str:
    """How the gateways name this session: the connections that carry it close when it ends (Web lab 5)."""
    return "session:" + token_hash(token)


async def create(conn: AsyncConnection, user_id: str) -> tuple[str, datetime]:
    """A new session of the user: (token for the cookie, when it ends)."""
    token = secrets.token_urlsafe(32)
    row = await (
        await conn.execute(
            """INSERT INTO session (token_hash, user_id, expires_at)
               VALUES (%s, %s, now() + make_interval(secs => %s)) RETURNING expires_at""",
            (token_hash(token), user_id, config.SESSION_TTL_S),
        )
    ).fetchone()
    return token, row["expires_at"]


async def user_of(conn: AsyncConnection, token: str) -> dict | None:
    return await (
        await conn.execute(
            """SELECT u.id, u.login, u.name, u.role
                 FROM session s JOIN app_user u ON u.id = s.user_id
                WHERE s.token_hash = %s AND s.expires_at > now()""",
            (token_hash(token),),
        )
    ).fetchone()


async def destroy(conn: AsyncConnection, token: str) -> bool:
    deleted = await conn.execute("DELETE FROM session WHERE token_hash = %s", (token_hash(token),))
    return deleted.rowcount > 0


def set_cookie(response: Response, token: str) -> None:
    response.set_cookie(
        COOKIE,
        token,
        max_age=config.SESSION_TTL_S,
        path="/",
        httponly=True,
        secure=config.COOKIE_SECURE,
        samesite="lax",
    )


def clear_cookie(response: Response) -> None:
    response.delete_cookie(COOKIE, path="/", httponly=True, secure=config.COOKIE_SECURE, samesite="lax")
