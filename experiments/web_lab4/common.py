"""Shared helpers of the Web lab 4 experiments: a long operation, the outbox, the worker, the simulator.

Like in the earlier labs an experiment works only with users and classes whose ids start with `x-` and
removes them with everything they produced (operations, events, notifications). It recreates the processes it
changes (`worker`, `publisher`, `external-sim`, app-a, app-b) and puts them back on defaults at the end.
"""

import json
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from web_lab2.common import (  # noqa: E402
    APP_A,
    APP_B,
    DB,
    REPO,
    Data,
    auth,
    environment,
    sh,
    wait_ready,
    write_csv,
    write_json,
)

__all__ = [
    "APP_A", "APP_B", "DB", "REPO", "SIM", "WEB", "Data4", "arm", "auth", "charge", "compose_up", "effects",
    "enroll", "environment", "experiment", "fault_hits", "logs", "restart_sim", "sh", "sim_calls", "wait_final",
    "wait_ready", "write_csv", "write_json",
]  # fmt: skip

WEB = "http://localhost:8080"
SIM = "http://localhost:8090"
RESULTS = REPO / "results" / "web-lab4"
COMPOSE = ("docker", "compose", "--profile", "core")


class Data4(Data):
    """Throw-away data plus what lab 4 adds to the database."""

    def credits(self, user: str) -> int:
        return self.db.execute("SELECT class_credits FROM membership WHERE member_id = %s", (user,)).fetchone()[0]

    def notifications(self, user: str) -> list[str]:
        rows = self.db.execute("SELECT kind FROM notifications WHERE user_id = %s ORDER BY id", (user,)).fetchall()
        return [row[0] for row in rows]

    def close(self) -> None:
        like = self.tag + "-%"
        for statement in (
            "DELETE FROM quarantine WHERE envelope #>> '{data,user_id}' LIKE %(like)s "
            "OR envelope #>> '{subject}' LIKE %(like)s",
            "DELETE FROM processed_messages WHERE event_id IN (SELECT id FROM outbox WHERE entity_id LIKE %(like)s "
            "OR envelope #>> '{data,user_id}' LIKE %(like)s)",
            "DELETE FROM notifications WHERE user_id LIKE %(like)s",
            "DELETE FROM operations WHERE user_id LIKE %(like)s",
            "DELETE FROM outbox WHERE entity_id LIKE %(like)s OR envelope #>> '{data,user_id}' LIKE %(like)s",
        ):
            self.db.execute(statement, {"like": like})
        super().close()


@contextmanager
def experiment(name: str) -> Iterator[tuple[Data4, Path, dict[str, Any]]]:
    out = RESULTS / name
    out.mkdir(parents=True, exist_ok=True)
    data = Data4()
    try:
        yield data, out, environment()
    finally:
        data.close()


def compose_up(*services: str, env: dict[str, str] | None = None, scale: dict[str, int] | None = None) -> None:
    args = [*COMPOSE, "up", "-d", "--no-deps", "--force-recreate"]
    for service, count in (scale or {}).items():
        args += ["--scale", f"{service}={count}"]
    sh(*args, *services, env=env)


def enroll(data: Data4, user: str, class_id: str | None = None) -> tuple[str, str]:
    """A confirmed enrollment paid by the membership: (class id, enrollment id)."""
    class_id = class_id or data.gym_class(5, guarded=False)
    headers = {**auth(user), "Idempotency-Key": str(uuid.uuid4())}
    response = httpx.post(f"{WEB}/v1/enrollments", json={"class_id": class_id}, headers=headers, timeout=15)
    response.raise_for_status()
    return class_id, response.json()["id"]


def charge(user: str, enrollment: str, key: str | None = None) -> httpx.Response:
    headers = {**auth(user), "Idempotency-Key": key or str(uuid.uuid4())}
    return httpx.post(f"{WEB}/v1/enrollments/{enrollment}/visits", headers=headers, timeout=15)


def wait_final(user: str, operation: str, seconds: float = 90, pause: float = 0.5) -> tuple[dict, float]:
    """Wait until the operation is final. Returns its body and the seconds waited."""
    started = time.monotonic()
    while time.monotonic() - started < seconds:
        body = httpx.get(f"{WEB}/v1/operations/{operation}", headers=auth(user), timeout=10).json()
        if body["state"] in {"succeeded", "failed"}:
            return body, time.monotonic() - started
        time.sleep(pause)
    raise RuntimeError(f"operation {operation} is not final after {seconds} s: {body}")


def effects(key: str) -> list[str]:
    """Effect ids the simulator made for the key (at most one for any key)."""
    return httpx.get(f"{SIM}/effects", params={"key": key}, timeout=10).json()["effects"][key]["ids"]


def sim_calls(key: str, since: str | None = None) -> dict[str, int]:
    """What the simulator logged for the key: 'final' answers computed and 'repeat' answers from memory."""
    args = [*COMPOSE, "logs", "--no-log-prefix", "--no-color"] + (["--since", since] if since else [])
    counts = {"final": 0, "repeat": 0}
    for raw in sh(*args, "external-sim").splitlines():
        try:
            line = json.loads(raw)
        except ValueError:
            continue
        if line.get("key") == key and line.get("event") in counts:
            counts[line["event"]] += 1
    return counts


def arm(place: str) -> None:
    """Put the fault file on the shared volume (see docs/faults.md)."""
    sh(*COMPOSE, "exec", "-T", "app-a", "touch", f"/faults/{place}")


def logs(service: str, since: str | None = None) -> list[dict]:
    """JSON lines of a service since a moment (RFC 3339), oldest first."""
    args = [*COMPOSE, "logs", "--no-log-prefix", "--no-color"]
    if since:
        args += ["--since", since]
    lines = []
    for raw in sh(*args, service).splitlines():
        try:
            lines.append(json.loads(raw))
        except ValueError:
            continue
    return lines


def fault_hits(place: str, since: str | None = None) -> int:
    return sum(1 for line in logs_all(since) if line.get("event") == "fault.hit" and line.get("place") == place)


def logs_all(since: str | None = None) -> list[dict]:
    return [line for service in ("publisher", "worker") for line in logs(service, since)]


KAFKA = "localhost:9094"
PARTITIONS = {"domain-events.dlq": 1}  # every other topic has three


def end_offsets(*topics: str) -> dict[tuple[str, int], int]:
    """Where each partition of the topics ends now (see PARTITIONS)."""
    import asyncio

    from aiokafka import AIOKafkaConsumer, TopicPartition

    async def look() -> dict[tuple[str, int], int]:
        consumer = AIOKafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False)
        await consumer.start()
        try:
            partitions = [TopicPartition(topic, p) for topic in topics for p in range(PARTITIONS.get(topic, 3))]
            ends = await consumer.end_offsets(partitions)
            return {(tp.topic, tp.partition): offset for tp, offset in ends.items()}
        finally:
            await consumer.stop()

    return asyncio.run(look())


def messages_since(offsets: dict[tuple[str, int], int], quiet_s: float = 1.5) -> list[dict]:
    """Every message written after `offsets` (as returned by end_offsets): topic, key, headers, event."""
    import asyncio

    from aiokafka import AIOKafkaConsumer, TopicPartition

    async def read() -> list[dict]:
        consumer = AIOKafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False)
        await consumer.start()
        try:
            partitions = [TopicPartition(topic, p) for topic, p in offsets]
            consumer.assign(partitions)
            for tp in partitions:
                consumer.seek(tp, offsets[(tp.topic, tp.partition)])
            found: list[dict] = []
            last = time.monotonic()
            while time.monotonic() - last < quiet_s:
                batch = await consumer.getmany(timeout_ms=300)
                for records in batch.values():
                    for r in records:
                        found.append(
                            {
                                "topic": r.topic,
                                "partition": r.partition,
                                "offset": r.offset,
                                "key": r.key.decode() if r.key else None,
                                "headers": {k: v.decode() for k, v in r.headers},
                                "event": json.loads(r.value),
                            }
                        )
                        last = time.monotonic()
            return found
        finally:
            await consumer.stop()

    return asyncio.run(read())


def restart_sim(**settings: object) -> None:
    """Recreate the simulator with SIM_* settings (the defaults of compose without them) and wait for it."""
    compose_up("external-sim", env={key: str(value) for key, value in settings.items()})
    for _ in range(60):
        try:
            if httpx.get(f"{SIM}/health", timeout=2).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise RuntimeError("the simulator did not start")
