"""Notification router (ROLE=router, Web lab 5, Д5.1).

With DELIVERY=fanout (the default) the router has nothing to do: every gateway reads `notifications` itself.
With DELIVERY=routed it reads `notifications` once and copies each event only to the gateways that have a valid
route of the user (table `gateway_route`), into the topic `notifications.<gateway>`. A user with no route gets
nothing from the router: what he misses he reads from the feed when he connects.
"""

import asyncio
import contextlib
import json

from aiokafka import AIOKafkaProducer
from aiokafka.structs import ConsumerRecord

from ..platform import config, db, kafka
from ..platform.jsonlog import log
from . import routes

_producer: AIOKafkaProducer | None = None
counters = {"read": 0, "sent": 0, "no_route": 0}


async def route(record: ConsumerRecord) -> None:
    assert _producer is not None
    try:
        event = json.loads(record.value)
        user_id = event["data"]["user_id"]
    except ValueError, KeyError, TypeError:
        log("router.bad_message", topic=record.topic, offset=record.offset)
        return
    counters["read"] += 1
    async with db.connection() as conn:
        targets = await routes.gateways_of(conn, user_id, config.ROUTE_REMOVAL)
    if not targets:
        counters["no_route"] += 1
    for gateway in targets:
        await kafka.send(_producer, f"notifications.{gateway}", user_id, event)
        counters["sent"] += 1
    if counters["read"] % 100 == 0:
        log("router.progress", **counters)


async def _read_forever() -> None:
    global _producer
    while True:
        try:
            if _producer is None:
                _producer = await kafka.start_producer()
            await kafka.consume("notifications", config.GROUP_ID, route)
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001 - the router survives a broker or database restart
            log("router.error", error=type(error).__name__, detail=str(error)[:200])
            if _producer is not None:
                with contextlib.suppress(Exception):
                    await _producer.stop()
                _producer = None
            await asyncio.sleep(2)


async def main(stop: asyncio.Event) -> None:
    if config.DELIVERY != "routed":
        log("router.idle", reason="DELIVERY is not routed")
        await stop.wait()
        return
    await db.open_pool(size=4)
    task = asyncio.create_task(_read_forever())
    try:
        await stop.wait()
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await task
        if _producer is not None:
            with contextlib.suppress(Exception):
                await _producer.stop()
        await db.close_pool()
