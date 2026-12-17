"""Refusing state-changing requests that another site makes with the user's cookie (Web lab 3, О3.3).

CORS decides who may READ an answer; an HTML form of another page is sent without asking it. So the
check is made here, before any route runs, from two headers a page cannot forge:

- Origin, if present, must be exactly the origin of our client;
- Sec-Fetch-Site must not be cross-site, and without an Origin it must not be same-site either
  (a page on another port of the same host is same-site and does get the SameSite=Lax cookie).

A request with neither header does not come from a browser page, and nobody's cookie is attached
to it behind their back, so it passes.
"""

from fastapi import FastAPI, Request, Response
from starlette.middleware.base import RequestResponseEndpoint

from ..platform import config
from ..platform.jsonlog import log
from ..platform.problems import Problem

SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


def refusal(method: str, origin: str | None, fetch_site: str | None) -> str | None:
    """Why the request must be refused, or None if it may proceed."""
    if method in SAFE_METHODS:
        return None
    if fetch_site == "cross-site":
        return "cross-site"
    if origin is not None:
        return None if origin == config.CLIENT_ORIGIN else "foreign-origin"
    if fetch_site == "same-site":
        return "same-site-without-origin"
    return None


async def guard(request: Request, call_next: RequestResponseEndpoint) -> Response:
    reason = refusal(request.method, request.headers.get("origin"), request.headers.get("sec-fetch-site"))
    if reason is not None:
        log("request.cross_origin_refused", reason=reason)
        problem = Problem(403, "cross-origin-request", "Requests from other sites may not change state")
        return problem.response(request.url.path)
    return await call_next(request)


def install(app: FastAPI) -> None:
    app.middleware("http")(guard)
