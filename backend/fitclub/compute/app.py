"""DPC API (ROLE=compute): turnstile, forecasts, reports, panel, coordinator state."""

import multiprocessing
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from ..platform import config, db, middleware, problems, service, telemetry
from ..platform.jsonlog import log
from . import coordinator, effects, entries, forecast, panel, reports


async def fail_interrupted() -> None:
    """The queue lives in memory. What a previous process of THIS instance left unfinished will never be processed.

    Requests of another instance (`accepted_by`) are in its memory and are not touched; rows without an owner come
    from a version that did not record it.
    """
    try:
        async with db.connection() as conn:
            cursor = await conn.execute(
                """UPDATE entry_request
                      SET state = 'failed', reason = 'service-restarted', finished_at = clock_timestamp()
                    WHERE state IN ('queued', 'processing') AND (accepted_by = %s OR accepted_by IS NULL)""",
                (config.INSTANCE,),
            )
        if cursor.rowcount:
            log("compute.interrupted_requests", count=cursor.rowcount)
    except Exception as exc:  # noqa: BLE001 - /health must come up even without the database
        log("compute.recovery_failed", error=type(exc).__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    # the processes of a computation start from the forkserver: it imports the code once, not once per process
    multiprocessing.set_forkserver_preload(["fitclub.compute.preload"])
    turnstile: entries.Turnstile = app.state.turnstile
    # coroutine workers take their connections from this pool: open them ahead, like the thread pool
    warm = config.WORKERS if config.WORKER_MODEL == "async" and config.EXECUTION == "local" else None
    # with Ray every task in flight delivers its effect through this pool
    extra = config.IN_FLIGHT_LIMIT if config.EXECUTION == "ray" else config.WORKERS
    await db.open_pool(size=config.POOL_SIZE + extra, min_size=warm)
    await fail_interrupted()
    await turnstile.engine.start()
    log(
        "compute.started",
        execution=config.EXECUTION,
        workers=turnstile.engine.workers,
        queue_capacity=config.QUEUE_CAPACITY,
        model=turnstile.engine.model,
    )
    yield
    app.state.forecasts.cancel_all()
    await turnstile.engine.stop()
    queued, processing = turnstile.engine.counts()
    await db.close_pool()
    log("compute.stopped", queued=queued, processing=processing, **turnstile.outcomes)


def create_app() -> FastAPI:
    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.turnstile = entries.Turnstile()
    app.state.turnstile.register_metrics()
    app.state.forecasts = forecast.Forecasts()
    receiver = effects.Receiver()
    receiver.register_metrics()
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
    app.include_router(entries.router(app.state.turnstile))
    app.include_router(effects.router(receiver))
    app.include_router(forecast.router(app.state.forecasts))
    app.include_router(reports.router())
    app.include_router(coordinator.router())
    app.include_router(panel.router())
    telemetry.install(app)
    return app
