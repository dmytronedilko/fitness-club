"""Domain event worker (ROLE=worker, Web lab 4, О4.3 and Д4.4).

The worker reads `domain-events` and acknowledges a message to the broker only after the effect of the
handler is committed. `visit.requested` is the long one: it calls the membership simulator with the key
equal to the id of the operation, and then, in ONE transaction, writes the state of the operation, the
change of the membership, the event `visit.charged`, the notification and the mark "handler, event".

Three results of the external call are told apart: accepted, rejected by a domain rule (a final answer, the
operation fails with the reason) and temporary unavailability (timeout, 503): it is tried again after a
pause, and after WORKER_ATTEMPTS attempts the event goes to quarantine (table `quarantine`, topic
`domain-events.dlq`) with the reason. Replaying from quarantine keeps the id of the event.
"""

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx
from aiokafka.structs import ConsumerRecord
from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from ..coordination.lamport import Lamport
from ..platform import config, db, kafka, outbox, telemetry
from ..platform.faults import fault
from ..platform.jsonlog import log
from ..realtime import feed
from ..web import seats

HANDLER = "worker"
RETRYABLE_REASON = "external-unavailable"
_http: httpx.AsyncClient | None = None


class Unavailable(Exception):
    """The external system did not give a final answer: try again later."""


# --- helpers


@asynccontextmanager
async def own_transactions() -> AsyncIterator[AsyncConnection]:
    """A connection on which every `conn.transaction()` is a real transaction and a read between two of them
    opens none. A pooled connection starts a transaction at the first statement, and then the wait for the external
    system would run inside it: the state `running` would not be visible and the locks would be held."""
    async with db.connection() as conn:
        await conn.set_autocommit(True)
        try:
            yield conn
        finally:
            await conn.set_autocommit(False)


async def claim(conn: AsyncConnection, event_id: str) -> bool:
    """Take the mark "handler, event". False means the effect of this event is already there."""
    row = await (
        await conn.execute(
            "INSERT INTO processed_messages (handler, event_id) VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING 1",
            (HANDLER, event_id),
        )
    ).fetchone()
    return row is not None


async def processed(conn: AsyncConnection, event_id: str) -> bool:
    row = await (
        await conn.execute("SELECT 1 FROM processed_messages WHERE handler = %s AND event_id = %s", (HANDLER, event_id))
    ).fetchone()
    return row is not None


async def notify(conn: AsyncConnection, user_id: str, kind: str, payload: dict[str, Any], event_id: str) -> None:
    """A notification for the user: the row of the feed and the outbox event for the gateways, one transaction."""
    await feed.append(conn, user_id, kind, payload, event_id)


# --- the external system


async def call_external(operation_id: str, data: dict[str, Any]) -> dict[str, Any]:
    assert _http is not None
    headers = {"Idempotency-Key": operation_id}
    if (parent := outbox.traceparent()) is not None:
        headers["traceparent"] = parent
    with telemetry.span("external.charge", operation=operation_id):
        try:
            response = await _http.post(
                f"{config.EXTERNAL_URL}/visits",
                json={
                    "member_id": data["user_id"],
                    "enrollment_id": data["enrollment_id"],
                    "class_id": data["class_id"],
                },
                headers=headers,
                timeout=config.EXTERNAL_TIMEOUT_S,
            )
        except httpx.HTTPError as error:
            raise Unavailable(f"{type(error).__name__}") from error
    if response.status_code != 200:
        raise Unavailable(f"HTTP {response.status_code}")
    return response.json()


# --- handlers


async def visit_requested(event: dict[str, Any]) -> None:
    data, event_id = event["data"], event["id"]
    operation_id = data["operation_id"]
    async with own_transactions() as conn:
        if await processed(conn, event_id):
            return
        async with conn.transaction():
            op = await (
                await conn.execute("SELECT state, reason FROM operations WHERE id = %s FOR UPDATE", (operation_id,))
            ).fetchone()
            if (
                op is None
                or op["state"] == "succeeded"
                or (op["state"] == "failed" and op["reason"] != RETRYABLE_REASON)
            ):
                return  # nothing to do: unknown, or already finished for good
            if op["state"] in {"pending", "failed"}:
                await conn.execute(
                    """UPDATE operations SET state = 'running', reason = NULL, version = version + 1, updated_at = now()
                        WHERE id = %s""",
                    (operation_id,),
                )
        credits = await (
            await conn.execute("SELECT class_credits FROM membership WHERE member_id = %s", (data["user_id"],))
        ).fetchone()
        if credits is None or credits["class_credits"] == 0:
            answer: dict[str, Any] = {"status": "rejected", "reason": "абонемент вичерпано", "local": True}
        else:
            answer = await call_external(operation_id, data)
        # the external effect (if any) is done, nothing of it is in our database yet
        fault("after_external_before_commit")
        await finish(conn, event, answer)


async def finish(conn: AsyncConnection, event: dict[str, Any], answer: dict[str, Any]) -> None:
    data, event_id = event["data"], event["id"]
    operation_id, user_id = data["operation_id"], data["user_id"]
    async with conn.transaction():
        if not await claim(conn, event_id):
            return
        reason, result = None, None
        if answer["status"] == "accepted":
            left = await (
                await conn.execute(
                    """UPDATE membership SET class_credits = class_credits - 1
                    WHERE member_id = %s AND class_credits > 0 RETURNING class_credits""",
                    (user_id,),
                )
            ).fetchone()
            if left is None:  # the credit was spent meanwhile; the external effect stays and is reported
                reason = "no-class-credits-left"
            else:
                result = {"effect_id": answer["effect_id"], "class_credits_left": left["class_credits"]}
        else:
            reason = answer.get("reason") or "rejected"
        state = "succeeded" if reason is None else "failed"
        changed = await (
            await conn.execute(
                """UPDATE operations SET state = %s, reason = %s, result = %s, version = version + 1, updated_at = now()
                    WHERE id = %s RETURNING version""",
                (state, reason, Jsonb(result) if result else None, operation_id),
            )
        ).fetchone()
        if state == "succeeded":
            await outbox.add(
                conn,
                "visit.charged",
                operation_id,
                changed["version"],
                {"operation_id": operation_id, "enrollment_id": data["enrollment_id"], "user_id": user_id, **result},
            )
            await notify(conn, user_id, "visit.charged", {"operation_id": operation_id, **result}, event_id)
        else:
            await notify(conn, user_id, "visit.failed", {"operation_id": operation_id, "reason": reason}, event_id)
        log("operation.finished", operation=operation_id, state=state, reason=reason)


async def _notified(event: dict[str, Any], users: list[tuple[str, str, dict[str, Any]]]) -> None:
    async with db.connection() as conn, conn.transaction():
        if not await claim(conn, event["id"]):
            return
        for user_id, kind, payload in users:
            await notify(conn, user_id, kind, payload, event["id"])


async def enrollment_created(event: dict[str, Any]) -> None:
    d = event["data"]
    if d["status"] == "enrolled":
        await _notified(
            event,
            [(d["user_id"], "enrollment.confirmed", {"enrollment_id": d["enrollment_id"], "class_id": d["class_id"]})],
        )
    else:
        await _notified(event, [])


async def seat_offered(event: dict[str, Any]) -> None:
    d = event["data"]
    payload = {
        "enrollment_id": d["enrollment_id"],
        "class_id": d["class_id"],
        "offer_expires_at": d["offer_expires_at"],
    }
    await _notified(event, [(d["user_id"], "seat.offered", payload)])


async def class_cancelled(event: dict[str, Any]) -> None:
    d = event["data"]
    await _notified(
        event,
        [
            (a["user_id"], "class.cancelled", {"class_id": d["class_id"], "enrollment_id": a["id"]})
            for a in d["affected"]
        ],
    )


_clock = Lamport()


async def seat_assigned(event: dict[str, Any]) -> None:
    """The DPC allocator assigned a freed seat (D6.2: the Lamport timestamp of the message is merged)."""
    data = event["data"]
    stamp = _clock.merge(int(data.get("lamport", 0)))
    async with db.connection() as conn, conn.transaction():
        outcome = await seats.apply_assignment(conn, data, stamp)
    log("worker.seat_assigned", assignment_id=data["assignment_id"], enrollment_id=data["enrollment_id"],
        generation=data.get("generation"), outcome=outcome, lamport=stamp)  # fmt: skip


HANDLERS = {
    "seat.assigned": seat_assigned,
    "visit.requested": visit_requested,
    "enrollment.created": enrollment_created,
    "seat.offered": seat_offered,
    "class.cancelled": class_cancelled,
}


# --- quarantine (Д4.4)


async def quarantine(event: dict[str, Any], reason: str, attempts: int) -> None:
    event_id = event.get("id") or str(uuid.uuid4())
    async with db.connection() as conn, conn.transaction():
        await conn.execute(
            """INSERT INTO quarantine (event_id, topic, envelope, reason, attempts) VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (event_id) DO UPDATE
                  SET reason = excluded.reason, attempts = excluded.attempts,
                      quarantined_at = now(), replayed_at = NULL""",
            (event_id, outbox.DOMAIN_EVENTS, Jsonb(event), reason, attempts),
        )
        await outbox.add(
            conn,
            "event.quarantined",
            event_id,
            1,
            {"event": event, "reason": reason, "attempts": attempts},
            topic=outbox.DLQ,
        )
        if event.get("type") == "visit.requested":
            data = event["data"]
            changed = await (
                await conn.execute(
                    """UPDATE operations SET state = 'failed', reason = %s, version = version + 1, updated_at = now()
                        WHERE id = %s AND state IN ('pending', 'running') RETURNING id""",
                    (RETRYABLE_REASON, data["operation_id"]),
                )
            ).fetchone()
            if changed:
                await notify(
                    conn,
                    data["user_id"],
                    "visit.failed",
                    {"operation_id": data["operation_id"], "reason": RETRYABLE_REASON},
                    event_id,
                )
    log("event.quarantined", event_id=event_id, reason=reason, attempts=attempts)


async def handle(record: ConsumerRecord) -> None:
    try:
        event = json.loads(record.value)
        handler = HANDLERS.get(event.get("type"))
    except ValueError, AttributeError:
        await quarantine({"raw": (record.value or b"").decode(errors="replace")}, "not a CloudEvents message", 1)
        return
    if handler is None:
        return  # an event of another consumer
    parent = next((value.decode() for name, value in record.headers if name == "traceparent"), event.get("traceparent"))
    reason = ""
    for attempt in range(1, config.WORKER_ATTEMPTS + 1):
        try:
            with telemetry.span(f"worker.{event['type']}", parent, event_id=event["id"], attempt=attempt):
                await handler(event)
            return
        except Exception as error:  # noqa: BLE001 - every failure is retried, then quarantined
            reason = f"{type(error).__name__}: {error}"[:300]
            log("worker.attempt_failed", event_id=event["id"], attempt=attempt, reason=reason)
            if attempt < config.WORKER_ATTEMPTS:
                await asyncio.sleep(config.WORKER_PAUSE_S)
    await quarantine(event, reason, config.WORKER_ATTEMPTS)


async def main(stop: asyncio.Event) -> None:
    global _http
    telemetry.install()
    await db.open_pool()
    _http = httpx.AsyncClient()
    consuming = asyncio.create_task(kafka.consume(outbox.DOMAIN_EVENTS, config.GROUP_ID, handle, stop))
    seating = asyncio.create_task(kafka.consume(outbox.SEAT_EVENTS, f"{config.GROUP_ID}-seats", handle, stop))
    try:
        # SIGTERM sets `stop`: the consumers finish the message in hand, commit it and end by themselves
        done, _ = await asyncio.wait({consuming, seating}, return_when=asyncio.FIRST_COMPLETED)
        if not stop.is_set():
            for task in done:
                task.result()  # a crash of a consumer is not hidden: the process ends and Docker restarts it
        _, late = await asyncio.wait({consuming, seating}, timeout=config.SHUTDOWN_TIMEOUT_S)
        if late:
            log("worker.shutdown_timeout", unfinished=len(late))
    finally:
        consuming.cancel()
        seating.cancel()
        await _http.aclose()
        await db.close_pool()
