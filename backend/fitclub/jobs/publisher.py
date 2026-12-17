"""Outbox publisher (ROLE=publisher, Web lab 4, О4.2).

One transaction takes a batch of unpublished rows with `FOR UPDATE SKIP LOCKED` (several publishers share
the work and never take the same row), sends them to the broker and marks them published only after the
broker has confirmed each message (`acks=all`). If the process dies between the send and the mark, the
rows are published again with the SAME event id: delivery is at least once and the consumers deduplicate.
"""

import asyncio
import contextlib

from aiokafka import AIOKafkaProducer

from ..platform import config, db, kafka, outbox, telemetry
from ..platform.faults import fault
from ..platform.jsonlog import log

TAKE = """SELECT seq, id, topic, message_key, type, envelope FROM outbox
           WHERE published_at IS NULL ORDER BY seq LIMIT %s FOR UPDATE SKIP LOCKED"""
MARK = "UPDATE outbox SET published_at = now(), attempts = attempts + 1 WHERE seq = ANY(%s)"


async def publish_batch(producer: AIOKafkaProducer) -> int:
    """Publish one batch. Returns how many events were sent; they are marked in the same transaction."""
    async with db.connection() as conn, conn.transaction():
        rows = await (await conn.execute(TAKE, (config.PUBLISH_BATCH,))).fetchall()
        if not rows:
            return 0
        # the rows are taken and locked, nothing is sent yet
        fault("publisher_before_send")
        for row in rows:
            with telemetry.span(
                "outbox.publish", row["envelope"].get("traceparent"), topic=row["topic"], type=row["type"]
            ):
                headers = {"ce_id": str(row["id"]), "ce_type": row["type"]}
                if (parent := outbox.traceparent()) is not None:
                    headers["traceparent"] = parent
                await kafka.send(producer, row["topic"], row["message_key"], row["envelope"], headers)
        await conn.execute(MARK, ([row["seq"] for row in rows],))
        log("outbox.published", count=len(rows), first_event=str(rows[0]["id"]))
        return len(rows)


async def main(stop: asyncio.Event) -> None:
    telemetry.install()
    await db.open_pool()
    producer: AIOKafkaProducer | None = None
    try:
        while not stop.is_set():
            try:
                if producer is None:
                    producer = await kafka.start_producer()
                sent = await publish_batch(producer)
            except Exception as error:  # noqa: BLE001 - the broker or the database may be away; the rows stay in the outbox
                log("outbox.publish_failed", error=type(error).__name__, detail=str(error)[:200])
                if producer is not None:
                    with contextlib.suppress(Exception):
                        await producer.stop()
                    producer = None
                sent = 0
                await _sleep(stop, 1.0)
            if not sent:
                await _sleep(stop, config.PUBLISH_POLL_S)
    finally:
        if producer is not None:
            with contextlib.suppress(Exception):
                await producer.stop()
        await db.close_pool()


async def _sleep(stop: asyncio.Event, seconds: float) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), seconds)
