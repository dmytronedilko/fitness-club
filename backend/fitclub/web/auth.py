"""Logging in and out, and the current user (Web lab 3, О3.1, Д3.1, Д3.3)."""

from fastapi import APIRouter, Request, Response

from ..platform import db, outbox
from ..platform.problems import Problem
from . import identity, login_limit, schemas, sessions, tokens
from .budget import BudgetRoute

router = APIRouter(prefix="/v1", route_class=BudgetRoute)


async def _check_password(request: Request, body: schemas.Credentials) -> str:
    attempt = await login_limit.take(body.login, login_limit.client_address(request))
    user_id = await sessions.authenticate(body.login, body.password.get_secret_value())
    if user_id is None:
        # one answer for an unknown login and for a wrong password
        raise Problem(401, "invalid-credentials", "Wrong login or password", headers={"WWW-Authenticate": "Bearer"})
    await attempt.succeeded()
    return user_id


async def _end_session(conn, cookie: str) -> bool:
    """Delete the session and tell the gateways, in one transaction, to close its connections (О5.1)."""
    user = await sessions.user_of(conn, cookie)
    if not await sessions.destroy(conn, cookie):
        return False
    if user is not None:
        await _announce_end(conn, user["id"], sessions.reference(cookie))
    return True


async def _announce_end(conn, user_id: str, reference: str) -> None:
    await outbox.add(conn, "session.ended", user_id, 1, {"user_id": user_id, "session_ref": reference})


@router.post("/auth/login")
async def login(request: Request, body: schemas.Credentials, response: Response) -> schemas.SessionInfo:
    user_id = await _check_password(request, body)
    async with db.connection() as conn:
        async with conn.transaction():
            # a login always makes a new token; the one the browser came with stops working
            if old := request.cookies.get(sessions.COOKIE):
                await _end_session(conn, old)
            token, expires_at = await sessions.create(conn, user_id)
    sessions.set_cookie(response, token)
    response.headers["Cache-Control"] = "no-store"
    return schemas.SessionInfo(expires_at=expires_at)


@router.post("/auth/token")
async def issue_token(request: Request, body: schemas.Credentials, response: Response) -> schemas.TokenInfo:
    token, expires_at = tokens.issue(await _check_password(request, body))
    response.headers["Cache-Control"] = "no-store"
    return schemas.TokenInfo(access_token=token, token_type="Bearer", expires_at=expires_at)


@router.post("/auth/logout", status_code=204)
async def logout(request: Request) -> Response:
    bearer = identity.bearer_token(request)
    async with db.connection() as conn:
        if bearer is not None:
            claims = tokens.read(bearer)
            if claims is None or await tokens.user_of(conn, claims) is None:
                raise identity.unauthenticated()
            async with conn.transaction():
                await tokens.revoke(conn, claims)
                await _announce_end(conn, claims.user_id, tokens.reference(claims))
            return Response(status_code=204)
        cookie = request.cookies.get(sessions.COOKIE)
        async with conn.transaction():
            if not cookie or not await _end_session(conn, cookie):
                raise identity.unauthenticated()
    response = Response(status_code=204)
    sessions.clear_cookie(response)
    return response


@router.get("/me")
async def me(user: identity.CurrentUser, response: Response) -> schemas.Me:
    response.headers["Cache-Control"] = "no-store"
    return schemas.Me(id=user.id, name=user.name, role=user.role)
