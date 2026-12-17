"""Login through an OpenID Connect provider, Keycloak on the stand (Web lab 3, Д3.2).

Authorization code flow with PKCE, done by the server: the browser only follows redirects and ends
up with the same session cookie as after a password login. Provider tokens never reach the browser.

The browser talks to the provider at OIDC_ISSUER, the server at OIDC_INTERNAL_URL (the name of the
container inside Compose). The issuer expected in the tokens is always OIDC_ISSUER.
"""

import base64
import hashlib
import hmac
import secrets
import uuid
from typing import Any
from urllib.parse import urlencode

import httpx
import jwt
from fastapi import APIRouter, Request
from fastapi.responses import RedirectResponse

from ..platform import config, db
from ..platform.jsonlog import log
from ..platform.problems import Problem
from . import sessions
from .budget import BudgetRoute

router = APIRouter(prefix="/v1/auth/oidc", route_class=BudgetRoute)

STATE_COOKIE = "oidc_state"
STATE_TTL_S = 600
_COOKIE_PATH = "/v1/auth/oidc"


def challenge_of(verifier: str) -> str:
    """The S256 code challenge of RFC 7636."""
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()


def role_of(roles: list[str]) -> str | None:
    """The role in FitClub for the realm roles of the provider. None: the account may not enter."""
    if "staff" in roles:
        return "staff"
    return "user" if "user" in roles else None


def _rejected(detail: str) -> Problem:
    return Problem(400, "oidc-login-rejected", "The login was not completed", detail)


def _unavailable() -> Problem:
    return Problem(503, "oidc-unavailable", "The identity provider does not answer", headers={"Retry-After": "5"})


@router.get("/login", status_code=302)
async def start() -> RedirectResponse:
    state, nonce, verifier = secrets.token_urlsafe(24), secrets.token_urlsafe(24), secrets.token_urlsafe(48)
    async with db.connection() as conn:
        await conn.execute(
            """INSERT INTO oidc_login (state, nonce, code_verifier, expires_at)
               VALUES (%s, %s, %s, now() + make_interval(secs => %s))""",
            (state, nonce, verifier, STATE_TTL_S),
        )
    query = urlencode(
        {
            "client_id": config.OIDC_CLIENT_ID,
            "response_type": "code",
            "scope": "openid profile",
            "redirect_uri": config.OIDC_REDIRECT_URI,
            "state": state,
            "nonce": nonce,
            "code_challenge": challenge_of(verifier),
            "code_challenge_method": "S256",
        }
    )
    response = RedirectResponse(f"{config.OIDC_ISSUER}/protocol/openid-connect/auth?{query}", status_code=302)
    # ties the answer of the provider to the browser that asked
    response.set_cookie(
        STATE_COOKIE,
        state,
        max_age=STATE_TTL_S,
        path=_COOKIE_PATH,
        httponly=True,
        secure=config.COOKIE_SECURE,
        samesite="lax",
    )
    return response


async def _exchange(code: str, verifier: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """Trade the code for tokens and return the verified claims: (ID token, access token)."""
    base = f"{config.OIDC_INTERNAL_URL}/protocol/openid-connect"
    try:
        async with httpx.AsyncClient(timeout=3) as client:
            answer = await client.post(
                f"{base}/token",
                data={
                    "grant_type": "authorization_code",
                    "code": code,
                    "redirect_uri": config.OIDC_REDIRECT_URI,
                    "code_verifier": verifier,
                    "client_id": config.OIDC_CLIENT_ID,
                    "client_secret": config.OIDC_CLIENT_SECRET,
                },
            )
            if answer.status_code in (400, 401):
                raise _rejected("The provider refused the authorization code")
            answer.raise_for_status()
            certs = await client.get(f"{base}/certs")
            certs.raise_for_status()
    except httpx.HTTPError as error:
        log("oidc.unavailable", error=type(error).__name__)
        raise _unavailable() from None

    keys = {key.key_id: key for key in jwt.PyJWKSet.from_dict(certs.json()).keys}

    def verified(token: str) -> dict[str, Any]:
        key = keys.get(jwt.get_unverified_header(token).get("kid"))
        if key is None:
            raise _rejected("The token is signed with an unknown key")
        return jwt.decode(
            token,
            key.key,
            algorithms=["RS256"],
            audience=config.OIDC_CLIENT_ID,
            issuer=config.OIDC_ISSUER,
            options={"require": ["iss", "sub", "aud", "exp", "iat"]},
        )

    tokens = answer.json()
    try:
        return verified(tokens["id_token"]), verified(tokens["access_token"])
    except (jwt.InvalidTokenError, KeyError) as error:
        log("oidc.token_rejected", error=type(error).__name__)
        raise _rejected("The tokens of the provider did not pass verification") from None


@router.get("/callback", status_code=303)
async def callback(
    request: Request, state: str | None = None, code: str | None = None, error: str | None = None
) -> RedirectResponse:
    expected = request.cookies.get(STATE_COOKIE)
    if not state or not expected or not hmac.compare_digest(state.encode(), expected.encode()):
        raise _rejected("This browser did not start this login")
    async with db.connection() as conn:
        started = await (
            await conn.execute(
                "DELETE FROM oidc_login WHERE state = %s AND expires_at > now() RETURNING nonce, code_verifier",
                (state,),
            )
        ).fetchone()
    if started is None:
        raise _rejected("This login was already used or has expired")
    if error or not code:
        raise _rejected("The provider did not return an authorization code")

    identity, access = await _exchange(code, started["code_verifier"])
    if not hmac.compare_digest(str(identity.get("nonce", "")).encode(), started["nonce"].encode()):
        raise _rejected("The ID token belongs to another login")
    role = role_of(access.get("realm_access", {}).get("roles", []))
    if role is None:
        raise Problem(403, "no-role", "The account has no role in FitClub")

    name = identity.get("name") or identity.get("preferred_username") or "Користувач"
    async with db.connection() as conn:
        async with conn.transaction():
            user = await (
                await conn.execute(
                    """INSERT INTO app_user (id, login, name, password_hash, role, oidc_issuer, oidc_subject)
                       VALUES (%(id)s, %(login)s, %(name)s, '-', %(role)s, %(issuer)s, %(subject)s)
                       ON CONFLICT (oidc_issuer, oidc_subject)
                       DO UPDATE SET name = excluded.name, role = excluded.role
                       RETURNING id""",
                    {
                        "id": f"u-oidc-{uuid.uuid4().hex}",
                        "login": f"oidc:{identity['sub']}",
                        "name": name,
                        "role": role,
                        "issuer": config.OIDC_ISSUER,
                        "subject": identity["sub"],
                    },
                )
            ).fetchone()
            token, _ = await sessions.create(conn, user["id"])

    response = RedirectResponse(config.CLIENT_ORIGIN + "/", status_code=303)
    sessions.set_cookie(response, token)
    response.delete_cookie(STATE_COOKIE, path=_COOKIE_PATH)
    response.headers["Cache-Control"] = "no-store"
    return response
