"""Load panel (DPC lab 5): finalized windows written by the stream job, and the same panel from a batch.

GET /v1/panel        finalized windows from PostgreSQL (the stream job writes only finalized ones)
GET /v1/panel/batch  the same windows computed from the same events of the topic WITHOUT Spark: read the topic to
                     the end, drop repeated event ids, put every event into its window by event time and keep
                     the windows that the watermark (largest event time - delay) has passed.

The rules of both are the ones of the task card: a window is [start, end), an event exactly on the end belongs to
the next window, `in` and `out` are counted separately, a repeated event_id counts once.
"""

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

from aiokafka import AIOKafkaConsumer, TopicPartition
from fastapi import APIRouter, Depends, Query
from psycopg.rows import dict_row

from ..platform import auth, config, db
from ..platform.problems import Problem

TABLE = r"^panel_[a-z0-9_]{1,40}$"
TOPIC = r"^[A-Za-z0-9._-]{1,100}$"
Table = Annotated[str, Query(pattern=TABLE)]
Topic = Annotated[str, Query(pattern=TOPIC)]

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MICRO = timedelta(microseconds=1)


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_time(text: Any) -> datetime | None:
    try:
        moment = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def window_starts(moment: datetime, width: timedelta, slide: timedelta) -> list[datetime]:
    """Starts of all windows [start, start + width) that hold the moment; a moment on a boundary is in the NEXT one."""
    since = (moment - EPOCH) // MICRO
    step, size = slide // MICRO, width // MICRO
    last = since - since % step
    return [EPOCH + timedelta(microseconds=start) for start in range(last, since - size, -step)]


def build_panel(
    events: list[dict[str, Any]], *, delay: timedelta, width: timedelta, slide: timedelta | None = None
) -> dict[str, Any]:
    """Finalized windows of the events; pure, so a test can check it against the control set."""
    slide = slide or width
    seen: set[str] = set()
    counters: dict[tuple[str, datetime], list[int]] = {}
    newest: datetime | None = None
    for event in events:
        moment = parse_time(event.get("event_time"))
        if not event.get("event_id") or moment is None:
            continue
        newest = moment if newest is None or moment > newest else newest
        if event["event_id"] in seen:
            continue
        seen.add(event["event_id"])
        if event.get("direction") not in ("in", "out"):
            continue  # a tick moves the clock and is not counted
        for start in window_starts(moment, width, slide):
            cell = counters.setdefault((event["club_id"], start), [0, 0])
            cell[0 if event["direction"] == "in" else 1] += 1
    watermark = newest - delay if newest else None
    windows = [
        {"club_id": club, "window_start": iso(start), "window_end": iso(start + width), "in": cell[0], "out": cell[1]}
        for (club, start), cell in sorted(counters.items(), key=lambda item: (item[0][1], item[0][0]))
        if watermark is not None and start + width <= watermark
    ]
    return {"watermark": iso(watermark) if watermark else None, "events": len(seen), "windows": windows}


async def read_topic(topic: str) -> list[dict[str, Any]]:
    """Every message of the topic up to the end offsets taken now (all partitions)."""
    consumer = AIOKafkaConsumer(bootstrap_servers=config.KAFKA_BOOTSTRAP, group_id=None, enable_auto_commit=False)
    await consumer.start()
    try:
        # a consumer without a subscription knows no partitions: ask the client for this topic's metadata
        await consumer._client.add_topic(topic)  # noqa: SLF001
        await consumer._client.force_metadata_update()  # noqa: SLF001
        partitions = [TopicPartition(topic, n) for n in sorted(consumer.partitions_for_topic(topic) or ())]
        if not partitions:
            raise Problem(404, "topic-not-found", "No such topic", topic)
        consumer.assign(partitions)
        await consumer.seek_to_beginning(*partitions)
        ends = await consumer.end_offsets(partitions)
        events: list[dict[str, Any]] = []
        for partition in partitions:
            while await consumer.position(partition) < ends[partition]:
                batch = await consumer.getmany(partition, timeout_ms=1000, max_records=5000)
                for record in batch.get(partition, []):
                    try:
                        value = json.loads(record.value)
                    except ValueError:
                        continue
                    if isinstance(value, dict):
                        events.append(value)
        return events
    finally:
        await consumer.stop()


def row_view(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "club_id": row["club_id"],
        "window_start": iso(row["window_start"]),
        "window_end": iso(row["window_end"]),
        "in": row["in_count"],
        "out": row["out_count"],
        "batch_id": row["batch_id"],
        "written_at": iso(row["written_at"]),
    }


def router() -> APIRouter:
    api = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])

    @api.get("/panel")
    async def get_panel(table: Table = "panel_window", club_id: str | None = None) -> dict[str, Any]:
        async with db.connection() as conn:
            cursor = await conn.cursor(row_factory=dict_row).execute(
                f"""SELECT club_id, window_start, window_end, in_count, out_count, batch_id, written_at
                      FROM {table} WHERE (%s::text IS NULL OR club_id = %s)
                     ORDER BY window_start, club_id""",
                (club_id, club_id),
            )  # fmt: skip
            rows = await cursor.fetchall()
        return {"source": "stream", "windows": [row_view(row) for row in rows]}

    @api.get("/panel/batch")
    async def get_batch(
        topic: Topic = config.PANEL_TOPIC,
        watermark_minutes: Annotated[float, Query(ge=0, le=1440)] = config.WATERMARK_MINUTES,
        window_minutes: Annotated[int, Query(ge=1, le=1440)] = config.WINDOW_MINUTES,
        slide_minutes: Annotated[int | None, Query(ge=1, le=1440)] = None,
        club_id: str | None = None,
    ) -> dict[str, Any]:
        events = await asyncio.wait_for(read_topic(topic), timeout=30)
        panel = await asyncio.to_thread(
            build_panel,
            events,
            delay=timedelta(minutes=watermark_minutes),
            width=timedelta(minutes=window_minutes),
            slide=timedelta(minutes=slide_minutes) if slide_minutes else None,
        )
        if club_id:
            panel["windows"] = [w for w in panel["windows"] if w["club_id"] == club_id]
        return {"source": "batch", "topic": topic, **panel}

    return api
