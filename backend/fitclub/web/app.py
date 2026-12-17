"""Web API (ROLE=api): app-a and app-b behind nginx."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from ..platform import cache, config, db, middleware, problems, service, telemetry
from ..platform.jsonlog import log
from . import classes, enrollments


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    log("api.started")
    yield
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
        allow_methods=["GET", "POST"],
        allow_headers=["Content-Type", "X-User-Id", "X-Request-ID", "traceparent"],
        expose_headers=["Location", "X-Request-ID", "Retry-After"],
    )
    middleware.install(app)
    problems.install(app)
    app.include_router(service.web_router())
    app.include_router(classes.router)
    app.include_router(enrollments.router)
    telemetry.install(app)
    return app
