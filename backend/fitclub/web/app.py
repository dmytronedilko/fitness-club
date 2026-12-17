"""Web API (ROLE=api): app-a and app-b behind nginx."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from ..platform import cache, config, db, middleware, problems, service, telemetry
from ..platform.jsonlog import log
from . import budget, classes, enrollments, maintenance


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    background = asyncio.create_task(maintenance.loop())
    log("api.started")
    yield
    background.cancel()
    with suppress(asyncio.CancelledError):
        await background
    await cache.close()
    await db.close_pool()
    log("api.stopped")


def create_app() -> FastAPI:
    # The contract is contracts/web.openapi.yaml, so the generated schema routes are off.
    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    # added before the request middleware, so that it runs inside it: a preflight answer
    # also gets X-Request-ID and a log line
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[config.CLIENT_ORIGIN],
        allow_methods=["GET", "POST", "PATCH"],
        allow_headers=["Content-Type", "X-User-Id", "X-Request-ID", "traceparent", "Idempotency-Key", "If-Match"],
        expose_headers=["Location", "X-Request-ID", "Retry-After", "ETag", "Idempotency-Replayed"],
    )
    middleware.install(app)
    problems.install(app)
    budget.install(app)
    app.include_router(service.web_router())
    app.include_router(classes.router)
    app.include_router(enrollments.router)
    telemetry.install(app)
    return app
