"""Web API (ROLE=api): app-a and app-b behind nginx."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from ..platform import cache, config, db, middleware, problems, service, telemetry
from ..platform.jsonlog import log
from . import auth, budget, classes, csrf, enrollments, maintenance, notifications, oidc, operations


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
    # From the outside in: request log, CORS (it answers preflights itself), the cross-site check, routes.
    csrf.install(app)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[config.CLIENT_ORIGIN],
        allow_credentials=True,
        allow_methods=["GET", "POST", "PATCH"],
        allow_headers=["Content-Type", "Authorization", "X-Request-ID", "traceparent", "Idempotency-Key", "If-Match"],
        expose_headers=["Location", "X-Request-ID", "Retry-After", "ETag", "Idempotency-Replayed"],
    )
    middleware.install(app)
    problems.install(app)
    budget.install(app)
    app.include_router(service.web_router())
    app.include_router(auth.router)
    app.include_router(oidc.router)
    app.include_router(classes.router)
    app.include_router(enrollments.router)
    app.include_router(operations.router)
    app.include_router(notifications.router)
    telemetry.install(app)
    return app
