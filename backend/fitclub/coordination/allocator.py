"""The seat allocator (ROLE=coordinator, DPC lab 6): two processes compete for one role.

The owner reads `seat-events` from the offsets that the resource has accepted, takes for every `seat.released` the first
waiting person without a live assignment (view `assignable_queue`) and writes the assignment to the resource under its
generation. The assignment travels to the Web part as `seat.assigned`.

Controlled faults (docs/faults.md): `/faults/slow_allocator` with the text `<instance> <seconds>` makes that
coordinator wait after it has taken a message and before it reads the queue (one time): a pause inside the decision,
where a frozen process would be. The coordinator does NOT check its lease between the decision and the write:
such a check would still leave a gap, the resource closes it.
"""

import asyncio
import json
import signal
from pathlib import Path

from aiokafka import AIOKafkaConsumer, TopicPartition

from ..platform import config, db, outbox
from ..platform.jsonlog import log
from . import resource
from .etcd import Etcd
from .lamport import Lamport
from .lease import Role


def slow_point(instance: str) -> float:
    """Seconds to wait if a pause for this instance is armed (the marker is taken, so it works once)."""
    if not config.FAULTS:
        return 0.0
    marker = Path(config.FAULT_DIR) / "slow_allocator"
    try:
        who, _, seconds = marker.read_text(encoding="utf-8").partition(" ")
        if who.strip() != instance:
            return 0.0
        marker.unlink()
    except FileNotFoundError, ValueError:
        return 0.0
    log("fault.hit", place="slow_allocator", seconds=seconds.strip())
    return float(seconds)


class Allocator:
    def __init__(self) -> None:
        self.owner = config.INSTANCE
        self.clock = Lamport()
        self.role = Role(Etcd(config.ETCD_URL), config.ROLE_KEY, self.owner, config.LEASE_TTL_S, config.LEASE_TTL_S / 3)
        self.stop = asyncio.Event()

    async def handled(self, release_id: str) -> bool:
        async with db.connection() as conn:
            row = await (
                await conn.execute(
                    "SELECT 1 FROM seat_history WHERE release_id = %s AND accepted AND op IN ('assign', 'skip')",
                    (release_id,),
                )
            ).fetchone()
        return row is not None

    async def handle(self, generation: int, record) -> bool:
        """Process one message. False: the resource refused the generation, step down."""
        event = json.loads(record.value)
        if event.get("type") != "seat.released":
            return True
        release_id, class_id = event["id"], event["data"]["class_id"]
        stamp = self.clock.tick()
        if await self.handled(release_id):  # the same release again (the publisher is at-least-once)
            log("coordinator.duplicate_release", release_id=release_id, lamport=stamp)
            return True
        if pause := slow_point(self.owner):
            await asyncio.sleep(pause)
        async with db.connection() as conn:
            candidate = await resource.pick_candidate(conn, class_id)
            stamp = self.clock.tick()
            log("coordinator.decided", release_id=release_id, class_id=class_id, generation=generation,
                enrollment_id=candidate and candidate["enrollment_id"], lamport=stamp)  # fmt: skip
            outcome = await resource.assign(
                conn, self.owner, generation, release_id=release_id, class_id=class_id,
                enrollment_id=candidate["enrollment_id"] if candidate else None,
                partition=record.partition, offset=record.offset, seen=stamp,
            )  # fmt: skip
        self.clock.merge(outcome.lamport)
        log("coordinator.assigned" if outcome.accepted else "coordinator.rejected", release_id=release_id,
            generation=generation, reason=outcome.reason, assignment_id=outcome.assignment_id,
            enrollment_id=outcome.enrollment_id, lamport=outcome.lamport)  # fmt: skip
        return outcome.accepted

    async def serve(self, generation: int) -> None:
        consumer = AIOKafkaConsumer(bootstrap_servers=config.KAFKA_BOOTSTRAP, group_id=None, enable_auto_commit=False)
        await consumer.start()
        try:
            topic = outbox.SEAT_EVENTS
            await consumer._client.add_topic(topic)  # noqa: SLF001 - a consumer without subscription knows no topics
            numbers: set[int] = set()
            for _ in range(50):  # the metadata may arrive late; an empty answer would mean "read nothing, silently"
                await consumer._client.force_metadata_update()  # noqa: SLF001
                numbers = consumer.partitions_for_topic(topic) or set()
                if numbers:
                    break
                await asyncio.sleep(0.2)
            if not numbers:
                raise RuntimeError(f"no partitions known for {topic}")
            partitions = [TopicPartition(topic, n) for n in sorted(numbers)]
            consumer.assign(partitions)
            async with db.connection() as conn:
                saved = await resource.progress(conn)
            ends = await consumer.end_offsets(partitions)
            for part in partitions:
                if saved.get(part.partition, 0) > ends[part]:
                    # the topic is shorter than the saved progress: it was recreated (the stand restarted,
                    # the database stayed), so every event in it is new; replay is safe, one assignment per release_id
                    log(
                        "coordinator.progress_reset",
                        partition=part.partition,
                        saved=saved[part.partition],
                        end=ends[part],
                    )
                    async with db.connection() as conn:
                        await conn.execute(
                            "UPDATE seat_progress SET next_offset = 0 WHERE partition = %s", (part.partition,)
                        )
                    saved[part.partition] = 0
                consumer.seek(part, saved.get(part.partition, 0))
            while not self.stop.is_set() and self.role.held:
                batch = await consumer.getmany(timeout_ms=300, max_records=1)
                for records in batch.values():
                    for record in records:
                        if not await self.handle(generation, record):
                            return
        finally:
            await consumer.stop()

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self.stop.set)
        await db.open_pool(size=4, min_size=1)
        log("coordinator.started", lease_ttl_s=config.LEASE_TTL_S, lamport=self.clock.tick())
        try:
            while not self.stop.is_set():
                try:
                    generation = await asyncio.to_thread(self.role.try_acquire)
                except OSError as error:  # etcd is not reachable: wait, a role cannot be taken without it
                    log("coordinator.etcd_unreachable", error=type(error).__name__)
                    generation = None
                if generation is None:
                    await asyncio.sleep(config.LEASE_POLL_S)
                    continue
                log("coordinator.acquired", generation=generation, lamport=self.clock.tick())
                try:
                    async with db.connection() as conn:
                        registered = await resource.register(conn, self.owner, generation, self.clock.value)
                    self.clock.merge(registered.lamport)
                    if registered.accepted:
                        log("coordinator.registered", generation=generation, lamport=registered.lamport)
                        await self.serve(generation)
                    else:
                        log("coordinator.register_rejected", generation=generation, reason=registered.reason)
                except Exception as error:  # noqa: BLE001 - a failure of the work gives the role back, not the process
                    log("coordinator.failed", error=f"{type(error).__name__}: {error}"[:200])
                    await asyncio.sleep(1)
                finally:
                    await asyncio.to_thread(self.role.release)
                    log("coordinator.released", generation=generation, lamport=self.clock.tick())
        finally:
            await asyncio.to_thread(self.role.release)
            await db.close_pool()
            log("coordinator.stopped", lamport=self.clock.tick())
