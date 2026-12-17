"""WebSocket gateway (ROLE=gateway): gateway-a and gateway-b behind nginx `location = /v1/ws`.

Foundation: the process with its service routes and a reader of the `notifications` topic in
the instance's own consumer group. The /v1/ws endpoint is added together with ws-tickets.
"""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiokafka.structs import ConsumerRecord
from fastapi import FastAPI

from ..platform import config, db, kafka, middleware, problems, service, telemetry
from ..platform.jsonlog import log


async def on_message(record: ConsumerRecord) -> None:
    log("gateway.message", topic=record.topic, partition=record.partition, offset=record.offset)


async def _read_forever(topic: str, group_id: str) -> None:
    """Keep reading even if the broker is not up yet or restarts."""
    while True:
        try:
            await kafka.consume(topic, group_id, on_message)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the reader must survive any error and retry
            log("gateway.reader_error", error=type(exc).__name__)
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool(size=4)
    reader = asyncio.create_task(_read_forever("notifications", config.GROUP_ID))
    log("gateway.started")
    yield
    reader.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await reader
    await db.close_pool()
    log("gateway.stopped")


def create_app() -> FastAPI:
    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    middleware.install(app)
    problems.install(app)
    app.include_router(service.web_router())
    telemetry.install(app)
    return app
