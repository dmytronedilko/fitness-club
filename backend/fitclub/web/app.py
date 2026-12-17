"""Web API (ROLE=api): app-a and app-b behind nginx."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from ..platform import cache, db, middleware, problems, service, telemetry
from ..platform.jsonlog import log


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
    middleware.install(app)
    problems.install(app)
    app.include_router(service.web_router())
    telemetry.install(app)
    return app
