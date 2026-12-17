"""DPC API (ROLE=compute): turnstile, forecasts, reports, panel, coordinator state."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from ..platform import config, db, middleware, problems, service, telemetry
from ..platform.jsonlog import log


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    log("compute.started")
    yield
    await db.close_pool()
    log("compute.stopped")


def create_app() -> FastAPI:
    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    middleware.install(app)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[config.CLIENT_ORIGIN],
        allow_methods=["*"],
        allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
        expose_headers=["Location", "Retry-After", "X-Request-ID"],
    )
    problems.install(app)
    app.include_router(service.dpc_router())
    telemetry.install(app)
    return app
