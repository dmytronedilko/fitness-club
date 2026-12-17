"""Web lab 3, without a database: the cross-site rule, JWT verification, PKCE, roles, login-limit keys."""

from datetime import UTC, datetime, timedelta

import jwt
import pytest
from fastapi.testclient import TestClient

from fitclub.platform import config
from fitclub.web import csrf, login_limit, oidc, sessions, tokens
from fitclub.web.app import create_app

CLIENT = config.CLIENT_ORIGIN


# --- О3.3


@pytest.mark.parametrize(
    ("origin", "fetch_site", "allowed"),
    [
        (CLIENT, "same-site", True),  # our client on :8081 calling :8080
        (CLIENT, "same-origin", True),
        (CLIENT, None, True),
        (None, None, True),  # curl, the course's checker
        (None, "none", True),
        (None, "same-origin", True),
        (None, "same-site", False),
        (None, "cross-site", False),
        (CLIENT, "cross-site", False),
        ("http://localhost:8082", "same-site", False),
        ("http://127.0.0.1:8082", "cross-site", False),
        ("http://evil.example", None, False),
        ("null", None, False),
        (CLIENT + ".evil.example", None, False),
        (CLIENT + "/", None, False),
    ],
)
def test_which_changing_requests_may_proceed(origin, fetch_site, allowed):
    assert (csrf.refusal("POST", origin, fetch_site) is None) is allowed


@pytest.mark.parametrize("method", ["GET", "HEAD", "OPTIONS"])
def test_safe_methods_are_not_refused(method):
    assert csrf.refusal(method, "http://evil.example", "cross-site") is None


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("POST", "/v1/enrollments"),
        ("PATCH", "/v1/enrollments/e1"),
        ("POST", "/v1/enrollments/e1/cancel"),
        ("POST", "/v1/enrollments/e1/accept"),
        ("POST", "/v1/classes/class-yoga/close"),
        ("POST", "/v1/auth/login"),
        ("POST", "/v1/auth/logout"),
    ],
)
def test_a_foreign_origin_is_refused_before_any_route_runs(method, path):
    # the database of the unit tests is unreachable: a 403 here proves that nothing was looked up
    response = TestClient(create_app()).request(method, path, headers={"Origin": "http://evil.example"})
    assert response.status_code == 403
    assert response.json()["type"].endswith("/cross-origin-request")
    assert "access-control-allow-origin" not in response.headers


def test_preflight_of_our_client_is_allowed_with_credentials():
    response = TestClient(create_app()).options(
        "/v1/enrollments",
        headers={
            "Origin": CLIENT,
            "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "content-type,idempotency-key",
        },
    )
    assert response.status_code == 200
    assert response.headers["access-control-allow-origin"] == CLIENT
    assert response.headers["access-control-allow-credentials"] == "true"


def test_preflight_of_another_origin_gets_no_permission():
    response = TestClient(create_app()).options(
        "/v1/enrollments", headers={"Origin": "http://localhost:8082", "Access-Control-Request-Method": "POST"}
    )
    assert response.status_code == 400
    assert "access-control-allow-origin" not in response.headers


# --- О3.1


@pytest.mark.parametrize("headers", [{}, {"X-User-Id": "u-visitor1"}, {"Authorization": "Basic abc"}])
def test_without_a_session_or_token_the_answer_is_401(headers):
    response = TestClient(create_app()).get("/v1/me", headers=headers)
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    assert response.json()["type"].endswith("/unauthenticated")


def test_the_cookie_is_http_only_and_same_site():
    from fastapi import Response

    response = Response()
    sessions.set_cookie(response, "t0ken")
    cookie = response.headers["set-cookie"].lower()
    assert "session=t0ken" in cookie
    assert "httponly" in cookie and "samesite=lax" in cookie and "path=/" in cookie


def test_only_a_hash_of_the_session_token_is_stored():
    assert sessions.token_hash("secret") != "secret"
    assert len(sessions.token_hash("secret")) == 64


# --- Д3.1


def test_an_issued_token_is_read_back():
    token, expires_at = tokens.issue("u-visitor1")
    claims = tokens.read(token)
    assert claims is not None
    assert (claims.user_id, claims.expires_at) == ("u-visitor1", expires_at)


def test_every_token_has_its_own_id():
    assert tokens.read(tokens.issue("u1")[0]).jti != tokens.read(tokens.issue("u1")[0]).jti


def test_an_expired_token_is_refused():
    token, _ = tokens.issue("u1", now=datetime.now(UTC) - timedelta(seconds=config.JWT_TTL_S + 5))
    assert tokens.read(token) is None


def _payload(**overrides):
    now = datetime.now(UTC)
    payload = {"iss": tokens.ISSUER, "sub": "u1", "jti": "j1", "iat": now, "exp": now + timedelta(minutes=5)}
    return {key: value for key, value in (payload | overrides).items() if value is not None}


@pytest.mark.parametrize(
    "token",
    [
        jwt.encode(_payload(), "another-secret-that-is-long-enough", algorithm="HS256"),
        jwt.encode(_payload(), None, algorithm="none"),
        jwt.encode(_payload(iss="somebody-else"), config.JWT_SECRET, algorithm="HS256"),
        jwt.encode(_payload(jti=None), config.JWT_SECRET, algorithm="HS256"),
        jwt.encode(_payload(exp=None), config.JWT_SECRET, algorithm="HS256"),
        "not-a-token",
    ],
    ids=["foreign-key", "alg-none", "wrong-issuer", "no-jti", "no-exp", "garbage"],
)
def test_a_token_that_we_did_not_issue_is_refused(token):
    assert tokens.read(token) is None


# --- Д3.2


def test_pkce_challenge_of_the_example_in_rfc_7636():
    verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
    assert oidc.challenge_of(verifier) == "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"


@pytest.mark.parametrize(
    ("roles", "role"),
    [(["user"], "user"), (["staff"], "staff"), (["user", "staff"], "staff"), (["offline_access"], None), ([], None)],
)
def test_role_from_the_realm_roles(roles, role):
    assert oidc.role_of(roles) == role


def test_a_callback_of_a_login_this_browser_did_not_start_is_refused():
    response = TestClient(create_app()).get("/v1/auth/oidc/callback", params={"state": "s", "code": "c"})
    assert response.status_code == 400
    assert response.json()["type"].endswith("/oidc-login-rejected")


# --- Д3.3


def test_the_counter_of_a_login_does_not_depend_on_the_address():
    base = login_limit.keys("visitor1", "10.0.0.1")
    assert login_limit.keys("visitor2", "10.0.0.1")[0] != base[0]
    assert login_limit.keys("visitor1", "10.0.0.2")[0] == base[0]
    assert login_limit.keys("visitor2", "10.0.0.1")[1] == base[1]


@pytest.mark.parametrize(
    ("header", "address"), [("203.0.113.9", "203.0.113.9"), ("1.1.1.1, 2.2.2.2, 203.0.113.9", "203.0.113.9")]
)
def test_only_the_address_appended_by_nginx_is_trusted(header, address):
    from starlette.requests import Request

    request = Request({"type": "http", "headers": [(b"x-forwarded-for", header.encode())], "client": ("10.9.9.9", 1)})
    assert login_limit.client_address(request) == address
