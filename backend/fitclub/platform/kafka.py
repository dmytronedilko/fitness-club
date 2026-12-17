"""Thin helpers over Kafka (aiokafka) for the publisher, the worker and the gateways."""

import json
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import ConsumerRecord

from . import config


async def start_producer() -> AIOKafkaProducer:
    """acks="all": send() returns after the broker stored the message (the outbox publisher relies on this)."""
    producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP, acks="all", enable_idempotence=True)
    await producer.start()
    return producer


async def send(
    producer: AIOKafkaProducer, topic: str, key: str, value: dict, headers: dict[str, str] | None = None
) -> None:
    await producer.send_and_wait(
        topic,
        key=key.encode(),
        value=json.dumps(value, ensure_ascii=False).encode(),
        headers=[(name, data.encode()) for name, data in (headers or {}).items()],
    )


async def consume(topic: str, group_id: str, handle: Callable[[ConsumerRecord], Awaitable[None]]) -> None:
    """Read `topic` in `group_id`; the offset is committed only after `handle` returned.

    If `handle` raises, the offset is not committed and the process stops: after a restart the
    message comes again.
    """
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        async for record in consumer:
            await handle(record)
            await consumer.commit()
    finally:
        await consumer.stop()
