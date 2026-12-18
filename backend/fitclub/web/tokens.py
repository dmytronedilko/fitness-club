"""JWT for clients without cookies, and their revocation (Web lab 3, Д3.1).

A JWT is valid because of its signature, so deleting it on the client changes nothing for a copy.
Logging out therefore records the token's id in PostgreSQL until the token would expire anyway.
JWT_REVOCATION=off switches the check off and reproduces the problem for the experiment.
"""

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import jwt
from psycopg import AsyncConnection

from ..platform import config

ALGORITHM = "HS256"
ISSUER = "fitclub-web"


@dataclass(frozen=True)
class Claims:
    user_id: str
    jti: str
    expires_at: datetime


def issue(user_id: str, now: datetime | None = None) -> tuple[str, datetime]:
    issued = (now or datetime.now(UTC)).replace(microsecond=0)
    expires = issued + timedelta(seconds=config.JWT_TTL_S)
    payload = {"iss": ISSUER, "sub": user_id, "jti": uuid.uuid4().hex, "iat": issued, "exp": expires}
    return jwt.encode(payload, config.JWT_SECRET, algorithm=ALGORITHM), expires


def read(token: str) -> Claims | None:
    """The claims of a token with a valid signature, issuer and lifetime, otherwise None."""
    try:
        payload = jwt.decode(
            token,
            config.JWT_SECRET,
            algorithms=[ALGORITHM],  # fixed here: the header of the token does not choose
            issuer=ISSUER,
            options={"require": ["iss", "sub", "jti", "iat", "exp"]},
        )
    except jwt.InvalidTokenError:
        return None
    if not isinstance(payload["jti"], str) or "\x00" in payload["jti"] or "\x00" in payload["sub"]:
        return None
    return Claims(payload["sub"], payload["jti"], datetime.fromtimestamp(payload["exp"], UTC))


def reference(claims: Claims) -> str:
    return "jwt:" + claims.jti


async def user_of(conn: AsyncConnection, claims: Claims) -> dict | None:
    # the role is read from the database, not from the token: a demoted user loses access at once
    return await (
        await conn.execute(
            """SELECT u.id, u.login, u.name, u.role FROM app_user u
                WHERE u.id = %(user)s
                  AND NOT (%(check)s AND EXISTS (SELECT 1 FROM revoked_token r WHERE r.jti = %(jti)s))""",
            {"user": claims.user_id, "jti": claims.jti, "check": config.JWT_REVOCATION},
        )
    ).fetchone()


async def revoke(conn: AsyncConnection, claims: Claims) -> None:
    await conn.execute(
        "INSERT INTO revoked_token (jti, expires_at) VALUES (%s, %s) ON CONFLICT DO NOTHING",
        (claims.jti, claims.expires_at),
    )
