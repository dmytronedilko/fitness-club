"""Request id and one JSON log line per request.

X-Request-ID is taken from the request when it looks sane, otherwise generated, and is returned
in every response. A valid W3C traceparent header adds its trace id to the log line as trace_id.
The log line has the route template (/v1/classes/{id}), never the path, the
query string, headers or bodies, so tickets, tokens and passwords cannot reach the log.
"""

import re
import time
import uuid

from fastapi import FastAPI, Request, Response
from starlette.middleware.base import RequestResponseEndpoint

from . import config, lifecycle, metrics, problems
from .jsonlog import log

_SANE_ID = re.compile(r"[A-Za-z0-9._:-]{1,128}")


# W3C Trace Context: version-traceid-parentid-flags, lowercase hex. Version ff is invalid, ids of
# only zeros are invalid, and only versions after 00 may carry more fields.
_TRACEPARENT = re.compile(r"([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}(-.*)?")


def _trace_id(header: str) -> str | None:
    match = _TRACEPARENT.fullmatch(header)
    if not match:
        return None
    version, trace_id, parent_id, rest = match.groups()
    if version == "ff" or (version == "00" and rest) or not int(trace_id, 16) or not int(parent_id, 16):
        return None
    return trace_id


def _route_template(request: Request) -> str:
    route = request.scope.get("route")
    return getattr(route, "path", "unmatched")


async def observe(request: Request, call_next: RequestResponseEndpoint) -> Response:
    incoming = request.headers.get("x-request-id", "")
    request_id = incoming if _SANE_ID.fullmatch(incoming) else str(uuid.uuid4())
    request.state.request_id = request_id

    started = time.perf_counter()
    status = 500
    try:
        with metrics.in_flight():
            try:
                response = await call_next(request)
            except Exception as exc:  # noqa: BLE001 - the answer is built here, so it gets the headers below
                response = problems.crash(request, exc)
        status = response.status_code
    finally:
        elapsed = time.perf_counter() - started
        route = _route_template(request)
        metrics.observe(request.method, route, status, elapsed)
        trace_id = _trace_id(request.headers.get("traceparent", ""))
        log(
            "http.request",
            **({"trace_id": trace_id} if trace_id else {}),
            request_id=request_id,
            method=request.method,
            route=route,
            status=status,
            duration_ms=round(elapsed * 1000, 1),
        )

    response.headers["X-Request-ID"] = request_id
    response.headers["X-Instance"] = config.INSTANCE
    response.headers["X-App-Version"] = config.APP_VERSION
    if lifecycle.is_draining():
        response.headers["Connection"] = "close"  # a keep-alive connection must not carry the next request here
    response.headers["Server-Timing"] = f"app;dur={elapsed * 1000:.1f}"
    return response


def install(app: FastAPI) -> None:
    app.middleware("http")(observe)
